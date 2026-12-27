use std::marker::PhantomData;

use crate::{
    byte_sync::{ByteStateDecoder, TransformedApplyResult},
    codec::StateCodec,
    error::DeltaError,
    packet::{DecodeConfig, Packet},
    runtime::RuntimeMetrics,
    v30_sync::{FastByteStateEncoder, V30Decision, V30Policy},
};

const CODEC_WIRE_VERSION: u8 = 5;

/// Combines application schema and codec identity using
/// length-prefixed components to avoid delimiter ambiguity.
fn stream_identity<T, C: StateCodec<T>>(schema: &str) -> String {
    format!(
        "delta-stream/codec-sync/v1:{}:{}:{}:{}",
        schema.len(),
        schema,
        C::CODEC_ID.len(),
        C::CODEC_ID,
    )
}

/// Result of applying a codec-based state update.
///
/// The synchronized state is available through
/// `CodecSubscriber::state()` without cloning it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodecApplyResult {
    Applied {
        sequence: u64,
    },
    NeedRecovery {
        local_sequence: Option<u64>,
        required_sequence: u64,
    },
    Duplicate {
        sequence: u64,
    },
}

/// Publishes typed application states using an explicit codec
/// and the adaptive byte synchronization engine.
pub struct CodecPublisher<T, C: StateCodec<T>> {
    codec: C,
    encoder: FastByteStateEncoder,
    _marker: PhantomData<T>,
}

impl<T, C: StateCodec<T>> CodecPublisher<T, C> {
    /// Creates a publisher using the default adaptive policy.
    pub fn new(schema: &str, codec: C) -> Result<Self, DeltaError> {
        Self::with_policy(schema, codec, V30Policy::default())
    }

    /// Starts building a codec-based publisher.
    pub fn builder(schema: &str, codec: C) -> CodecPublisherBuilder<T, C> {
        CodecPublisherBuilder {
            schema: schema.to_owned(),
            codec,
            policy: V30Policy::default(),
            _marker: PhantomData,
        }
    }

    /// Creates a publisher using an explicit encoding policy.
    pub fn with_policy(schema: &str, codec: C, policy: V30Policy) -> Result<Self, DeltaError> {
        let identity = stream_identity::<T, C>(schema);

        let encoder = FastByteStateEncoder::with_policy(&identity, policy)
            .with_wire_version(CODEC_WIRE_VERSION)?;

        Ok(Self {
            codec,
            encoder,
            _marker: PhantomData,
        })
    }

    /// Serializes application state and produces a snapshot
    /// or delta packet.
    ///
    /// Serialization failure does not advance the encoder.
    pub fn update(&mut self, state: &T) -> Result<Packet, DeltaError> {
        let bytes = self.codec.encode(state)?;

        self.encoder.encode(&bytes)
    }

    /// Encodes application state into transport-independent bytes.
    pub fn encode(&mut self, state: &T) -> Result<Vec<u8>, DeltaError> {
        self.update(state)?.encode_with_version(CODEC_WIRE_VERSION)
    }

    /// Builds a recovery snapshot from the last committed
    /// serialized state without advancing the stream.
    ///
    /// Returns an error if no state has been committed.
    pub fn recovery_snapshot(&self) -> Result<Packet, DeltaError> {
        self.encoder.committed_recovery_snapshot()
    }

    /// Encodes a committed recovery snapshot for transport.
    ///
    /// Does not advance the sequence or modify encoder metrics.
    pub fn recovery_bytes(&self) -> Result<Vec<u8>, DeltaError> {
        self.recovery_snapshot()?
            .encode_with_version(CODEC_WIRE_VERSION)
    }

    /// Returns the current publisher sequence.
    pub fn sequence(&self) -> u64 {
        self.encoder.sequence()
    }

    /// Returns the wire version used by codec-based streams.
    pub fn wire_version(&self) -> u8 {
        CODEC_WIRE_VERSION
    }

    /// Returns runtime encoding metrics.
    pub fn metrics(&self) -> &RuntimeMetrics {
        self.encoder.metrics()
    }

    /// Returns the most recent adaptive encoding decision.
    pub fn last_decision(&self) -> Option<&V30Decision> {
        self.encoder.last_decision()
    }
}

/// Builder for codec-based publishers.
pub struct CodecPublisherBuilder<T, C: StateCodec<T>> {
    schema: String,
    codec: C,
    policy: V30Policy,
    _marker: PhantomData<T>,
}

impl<T, C: StateCodec<T>> CodecPublisherBuilder<T, C> {
    /// Replaces the byte synchronization policy.
    pub fn adaptive_policy(mut self, policy: V30Policy) -> Self {
        self.policy = policy;
        self
    }

    /// Enables or disables zstd compression candidates.
    pub fn compression(mut self, enabled: bool) -> Self {
        self.policy.enable_zstd = enabled;
        self
    }

    /// Sets the zstd compression level.
    pub fn zstd_level(mut self, level: i32) -> Self {
        self.policy.zstd_level = level;
        self
    }

    /// Builds the codec-based publisher.
    pub fn build(self) -> Result<CodecPublisher<T, C>, DeltaError> {
        CodecPublisher::with_policy(&self.schema, self.codec, self.policy)
    }
}

/// Receives codec-based state updates.
///
/// Candidate bytes are validated and deserialized before
/// committing synchronized state and sequence.
pub struct CodecSubscriber<T, C: StateCodec<T>> {
    codec: C,
    decoder: ByteStateDecoder,
    state: Option<T>,
    decode_config: DecodeConfig,
}

impl<T, C: StateCodec<T>> CodecSubscriber<T, C> {
    /// Creates an empty subscriber.
    pub fn new(schema: &str, codec: C) -> Self {
        Self::with_decode_config(schema, codec, DecodeConfig::default())
    }

    /// Creates a subscriber with explicit decoding limits.
    pub fn with_decode_config(schema: &str, codec: C, decode_config: DecodeConfig) -> Self {
        let identity = stream_identity::<T, C>(schema);

        Self {
            codec,
            decoder: ByteStateDecoder::with_decode_config(&identity, decode_config),
            state: None,
            decode_config,
        }
    }

    /// Parses and applies transport-independent packet bytes.
    pub fn receive(&mut self, bytes: &[u8]) -> Result<CodecApplyResult, DeltaError> {
        let packet = Packet::from_bytes_with_config(bytes, &self.decode_config)?;

        self.apply(packet)
    }

    /// Applies a snapshot or delta packet.
    ///
    /// Codec streams require reconstructed-state integrity.
    /// Failed deserialization leaves synchronized state unchanged.
    pub fn apply(&mut self, packet: Packet) -> Result<CodecApplyResult, DeltaError> {
        if packet.target_hash.is_none() {
            return Err(DeltaError::InvalidPacket(
                "codec streams require V5 target integrity".into(),
            ));
        }

        let codec = &self.codec;

        let result = self
            .decoder
            .apply_transformed(packet, |bytes| codec.decode(bytes))?;

        match result {
            TransformedApplyResult::Applied { sequence, state } => {
                self.state = Some(state);

                Ok(CodecApplyResult::Applied { sequence })
            }

            TransformedApplyResult::NeedRecovery {
                local_sequence,
                required_sequence,
            } => Ok(CodecApplyResult::NeedRecovery {
                local_sequence,
                required_sequence,
            }),

            TransformedApplyResult::Duplicate { sequence } => {
                Ok(CodecApplyResult::Duplicate { sequence })
            }
        }
    }

    /// Returns the last synchronized application state.
    pub fn state(&self) -> Option<&T> {
        self.state.as_ref()
    }

    /// Returns the last applied sequence.
    pub fn sequence(&self) -> Option<u64> {
        self.decoder.sequence()
    }

    /// Clears synchronized bytes, typed state and sequence.
    pub fn reset(&mut self) {
        self.decoder.reset();
        self.state = None;
    }
}
