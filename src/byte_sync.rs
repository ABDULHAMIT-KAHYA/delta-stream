use crate::{
    error::DeltaError,
    packet::{
        DecodeConfig, Packet, PacketKind, DEFAULT_WIRE_VERSION, MAX_LOGICAL_PAYLOAD,
        MIN_WIRE_VERSION, WIRE_VERSION,
    },
    smart_delta::{self, AdaptiveTuner, SmartDeltaKind, SmartDeltaPolicy},
    sync::fnv1a64,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ByteEncodeMode {
    Snapshot,
    SnapshotZstd,
    Delta(SmartDeltaKind),
    DeltaZstd(SmartDeltaKind),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ByteEncodeDecision {
    pub mode: ByteEncodeMode,
    pub selected_bytes: usize,
    pub snapshot_bytes: usize,
    pub candidates_considered: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct V25Policy {
    pub smart_delta: SmartDeltaPolicy,
    pub enable_zstd: bool,
    pub zstd_level: i32,
    pub min_compression_savings: usize,
    pub compression_cpu_penalty_bytes: usize,
}

impl Default for V25Policy {
    fn default() -> Self {
        Self {
            smart_delta: SmartDeltaPolicy::default(),
            enable_zstd: cfg!(feature = "zstd-compression"),
            zstd_level: 1,
            min_compression_savings: 8,
            compression_cpu_penalty_bytes: 0,
        }
    }
}

#[derive(Debug)]
pub struct ByteStateEncoder {
    sequence: u64,
    wire_version: u8,
    previous: Option<Vec<u8>>,
    schema_hash: u64,
    policy: V25Policy,
    tuner: AdaptiveTuner,
    last_decision: Option<ByteEncodeDecision>,
}

impl ByteStateEncoder {
    pub fn new(schema_name: &str) -> Self {
        Self::with_policy(schema_name, V25Policy::default())
    }

    pub fn with_policy(schema_name: &str, policy: V25Policy) -> Self {
        Self {
            sequence: 0,
            wire_version: DEFAULT_WIRE_VERSION,
            previous: None,
            schema_hash: fnv1a64(schema_name.as_bytes()),
            policy,
            tuner: AdaptiveTuner::new(),
            last_decision: None,
        }
    }

    pub fn with_wire_version(mut self, version: u8) -> Result<Self, DeltaError> {
        if !(MIN_WIRE_VERSION..=WIRE_VERSION).contains(&version) {
            return Err(DeltaError::ProtocolVersionRange {
                received: version,
                min_supported: MIN_WIRE_VERSION,
                max_supported: WIRE_VERSION,
            });
        }
        if self.sequence != 0 && self.wire_version != version {
            return Err(DeltaError::InvalidState(
                "cannot change wire version after encoding",
            ));
        }
        self.wire_version = version;
        Ok(self)
    }

    pub fn wire_version(&self) -> u8 {
        self.wire_version
    }

    pub fn encode(&mut self, current: &[u8]) -> Result<Packet, DeltaError> {
        if current.len() > MAX_LOGICAL_PAYLOAD {
            return Err(DeltaError::ResourceLimit("byte state size"));
        }
        let sequence = self
            .sequence
            .checked_add(1)
            .ok_or(DeltaError::InvalidState("sequence exhausted"))?;
        let mut tuner = self.tuner;
        let snapshot = Packet::snapshot(
            sequence,
            fnv1a64(current),
            self.schema_hash,
            current.to_vec(),
        );
        let target_hash = snapshot.base_hash;
        let snapshot = if self.wire_version == 5 {
            snapshot.with_target_hash(target_hash)
        } else {
            snapshot
        };
        let snapshot_bytes = snapshot.encoded_len();
        let mut best = snapshot.clone();
        let mut mode = ByteEncodeMode::Snapshot;
        let mut best_score = snapshot_bytes;
        let mut considered = 1usize;

        if self.policy.enable_zstd && tuner.should_try_zstd(snapshot.payload.len()) {
            let compressed = snapshot
                .zstd_candidate(self.policy.zstd_level, self.policy.min_compression_savings)?;
            considered += 1;
            tuner.observe_compression(snapshot.encoded_len(), compressed.encoded_len());
            let score = compressed
                .encoded_len()
                .saturating_add(if compressed.is_compressed() {
                    self.policy.compression_cpu_penalty_bytes
                } else {
                    0
                });
            if compressed.is_compressed() && score < best_score {
                best_score = score;
                best = compressed;
                mode = ByteEncodeMode::SnapshotZstd;
            }
        }

        if let Some(previous) = &self.previous {
            let previous_hash = fnv1a64(previous);
            for candidate in
                smart_delta::encode_candidates(previous, current, self.policy.smart_delta)?
            {
                let delta = Packet::delta(
                    sequence,
                    sequence - 1,
                    previous_hash,
                    self.schema_hash,
                    candidate.payload,
                );
                let delta = if self.wire_version == 5 {
                    delta.with_target_hash(target_hash)
                } else {
                    delta
                };
                if delta.payload.len() > MAX_LOGICAL_PAYLOAD {
                    continue;
                }
                considered += 1;
                if delta.encoded_len() < best_score {
                    best_score = delta.encoded_len();
                    best = delta.clone();
                    mode = ByteEncodeMode::Delta(candidate.kind);
                }

                if self.policy.enable_zstd && tuner.should_try_zstd(delta.payload.len()) {
                    let compressed = delta.zstd_candidate(
                        self.policy.zstd_level,
                        self.policy.min_compression_savings,
                    )?;
                    considered += 1;
                    tuner.observe_compression(delta.encoded_len(), compressed.encoded_len());
                    let score =
                        compressed
                            .encoded_len()
                            .saturating_add(if compressed.is_compressed() {
                                self.policy.compression_cpu_penalty_bytes
                            } else {
                                0
                            });
                    if compressed.is_compressed() && score < best_score {
                        best_score = score;
                        best = compressed;
                        mode = ByteEncodeMode::DeltaZstd(candidate.kind);
                    }
                }
            }
        }

        best.validate_wire()?;
        self.sequence = sequence;
        self.tuner = tuner;
        self.previous = Some(current.to_vec());
        self.last_decision = Some(ByteEncodeDecision {
            mode,
            selected_bytes: best.encoded_len(),
            snapshot_bytes,
            candidates_considered: considered,
        });
        Ok(best)
    }

    pub fn recovery_snapshot(&self, current: &[u8]) -> Result<Packet, DeltaError> {
        if current.len() > MAX_LOGICAL_PAYLOAD {
            return Err(DeltaError::ResourceLimit("byte state size"));
        }
        let snapshot = Packet::snapshot(
            self.sequence,
            fnv1a64(current),
            self.schema_hash,
            current.to_vec(),
        );
        let target_hash = snapshot.base_hash;
        let snapshot = if self.wire_version == 5 {
            snapshot.with_target_hash(target_hash)
        } else {
            snapshot
        };
        if self.policy.enable_zstd && self.tuner.should_try_zstd(snapshot.payload.len()) {
            snapshot.zstd_candidate(self.policy.zstd_level, self.policy.min_compression_savings)
        } else {
            Ok(snapshot)
        }
    }

    pub fn sequence(&self) -> u64 {
        self.sequence
    }
    pub fn last_decision(&self) -> Option<&ByteEncodeDecision> {
        self.last_decision.as_ref()
    }
    pub fn tuner(&self) -> AdaptiveTuner {
        self.tuner
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ByteApplyResult {
    Applied {
        sequence: u64,
        state: Vec<u8>,
    },
    NeedRecovery {
        local_sequence: Option<u64>,
        required_sequence: u64,
    },
    Duplicate {
        sequence: u64,
    },
}

/// Internal result of a validated state transformation.
pub(crate) enum TransformedApplyResult<T> {
    Applied {
        sequence: u64,
        state: T,
    },
    NeedRecovery {
        local_sequence: Option<u64>,
        required_sequence: u64,
    },
    Duplicate {
        sequence: u64,
    },
}

#[derive(Debug)]
pub struct ByteStateDecoder {
    sequence: Option<u64>,
    state: Option<Vec<u8>>,
    schema_hash: u64,
    decode_config: DecodeConfig,
}

impl ByteStateDecoder {
    pub fn new(schema_name: &str) -> Self {
        Self::with_decode_config(schema_name, DecodeConfig::default())
    }

    /// Bounds both packet decoding and reconstructed byte-state size.
    pub fn with_decode_config(schema_name: &str, decode_config: DecodeConfig) -> Self {
        Self {
            sequence: None,
            state: None,
            schema_hash: fnv1a64(schema_name.as_bytes()),
            decode_config,
        }
    }

    pub fn apply(&mut self, packet: Packet) -> Result<ByteApplyResult, DeltaError> {
        match self.apply_transformed(packet, |bytes| Ok(bytes.to_vec()))? {
            TransformedApplyResult::Applied { sequence, state } => {
                Ok(ByteApplyResult::Applied { sequence, state })
            }
            TransformedApplyResult::NeedRecovery {
                local_sequence,
                required_sequence,
            } => Ok(ByteApplyResult::NeedRecovery {
                local_sequence,
                required_sequence,
            }),
            TransformedApplyResult::Duplicate { sequence } => {
                Ok(ByteApplyResult::Duplicate { sequence })
            }
        }
    }

    /// Validates and transforms candidate bytes before committing state.
    /// A failed transformation leaves the decoder unchanged.
    pub(crate) fn apply_transformed<T, F>(
        &mut self,
        packet: Packet,
        transform: F,
    ) -> Result<TransformedApplyResult<T>, DeltaError>
    where
        F: FnOnce(&[u8]) -> Result<T, DeltaError>,
    {
        packet.validate_with_config(&self.decode_config)?;
        if packet.schema_hash != self.schema_hash {
            return Err(DeltaError::SchemaMismatch {
                expected: self.schema_hash,
                received: packet.schema_hash,
            });
        }
        if self.sequence.is_some_and(|seq| packet.sequence <= seq) {
            return Ok(TransformedApplyResult::Duplicate {
                sequence: packet.sequence,
            });
        }
        let payload = packet.logical_payload_with_config(&self.decode_config)?;
        let next = match packet.kind {
            PacketKind::Snapshot => {
                if fnv1a64(&payload) != packet.base_hash {
                    return Err(DeltaError::InvalidState("byte snapshot hash mismatch"));
                }
                payload
            }
            PacketKind::Delta => {
                if self.sequence != Some(packet.base_sequence) {
                    return Ok(TransformedApplyResult::NeedRecovery {
                        local_sequence: self.sequence,
                        required_sequence: packet.base_sequence,
                    });
                }
                let base = self
                    .state
                    .as_ref()
                    .ok_or(DeltaError::InvalidState("byte decoder has no base state"))?;
                if fnv1a64(base) != packet.base_hash {
                    return Ok(TransformedApplyResult::NeedRecovery {
                        local_sequence: self.sequence,
                        required_sequence: packet.base_sequence,
                    });
                }
                smart_delta::apply_with_limit(
                    base,
                    &payload,
                    self.decode_config.max_decompressed_bytes,
                )?
            }
        };
        if packet.kind == PacketKind::Delta && packet.target_hash.is_some() {
            packet.verify_target_hash(fnv1a64(&next))?;
        }

        // Complete all fallible transformation work before commit.
        let transformed = transform(&next)?;
        self.state = Some(next);
        self.sequence = Some(packet.sequence);
        Ok(TransformedApplyResult::Applied {
            sequence: packet.sequence,
            state: transformed,
        })
    }

    pub fn state(&self) -> Option<&[u8]> {
        self.state.as_deref()
    }
    pub fn sequence(&self) -> Option<u64> {
        self.sequence
    }
    pub fn reset(&mut self) {
        self.sequence = None;
        self.state = None;
    }
}
#[cfg(test)]
mod transactional_tests {
    use super::*;

    const SCHEMA: &str = "transactional-test/v1";

    fn snapshot(sequence: u64, bytes: &[u8]) -> Packet {
        let hash = fnv1a64(bytes);

        Packet::snapshot(sequence, hash, fnv1a64(SCHEMA.as_bytes()), bytes.to_vec())
            .with_target_hash(hash)
    }

    #[test]
    fn failed_initial_transformation_preserves_empty_state() {
        let mut decoder = ByteStateDecoder::new(SCHEMA);

        let result = decoder.apply_transformed(snapshot(1, b"invalid"), |bytes| {
            Ok(serde_json::from_slice::<u64>(bytes)?)
        });

        assert!(result.is_err());
        assert_eq!(decoder.sequence(), None);
        assert_eq!(decoder.state(), None);
    }

    #[test]
    fn failed_transformation_preserves_previous_state() {
        let mut decoder = ByteStateDecoder::new(SCHEMA);

        decoder.apply(snapshot(1, b"42")).unwrap();

        let result = decoder.apply_transformed(snapshot(2, b"invalid"), |bytes| {
            Ok(serde_json::from_slice::<u64>(bytes)?)
        });

        assert!(result.is_err());
        assert_eq!(decoder.sequence(), Some(1));
        assert_eq!(decoder.state(), Some(b"42".as_slice()));
    }

    #[test]
    fn valid_retry_succeeds_after_failed_transformation() {
        let mut decoder = ByteStateDecoder::new(SCHEMA);

        decoder.apply(snapshot(1, b"42")).unwrap();

        let packet = snapshot(2, b"84");

        let failed = decoder.apply_transformed(packet.clone(), |_| -> Result<u64, DeltaError> {
            Err(DeltaError::InvalidState("transformation rejected"))
        });

        assert!(failed.is_err());
        assert_eq!(decoder.sequence(), Some(1));
        assert_eq!(decoder.state(), Some(b"42".as_slice()));

        let result = decoder
            .apply_transformed(packet, |bytes| Ok(serde_json::from_slice::<u64>(bytes)?))
            .unwrap();

        assert!(matches!(
            result,
            TransformedApplyResult::Applied {
                sequence: 2,
                state: 84,
            }
        ));

        assert_eq!(decoder.sequence(), Some(2));
        assert_eq!(decoder.state(), Some(b"84".as_slice()));
    }

    #[test]
    fn duplicate_does_not_invoke_transformation() {
        let mut decoder = ByteStateDecoder::new(SCHEMA);
        let packet = snapshot(1, b"42");

        decoder.apply(packet.clone()).unwrap();

        let result = decoder
            .apply_transformed(packet, |_| -> Result<(), DeltaError> {
                panic!("duplicate invoked transformation");
            })
            .unwrap();

        assert!(matches!(
            result,
            TransformedApplyResult::Duplicate { sequence: 1 }
        ));

        assert_eq!(decoder.sequence(), Some(1));
        assert_eq!(decoder.state(), Some(b"42".as_slice()));
    }

    #[test]
    fn recovery_does_not_invoke_transformation() {
        let mut decoder = ByteStateDecoder::new(SCHEMA);

        let packet = Packet::delta(2, 1, fnv1a64(b"42"), fnv1a64(SCHEMA.as_bytes()), vec![0])
            .with_target_hash(fnv1a64(b"84"));

        let result = decoder
            .apply_transformed(packet, |_| -> Result<(), DeltaError> {
                panic!("recovery invoked transformation");
            })
            .unwrap();

        assert!(matches!(
            result,
            TransformedApplyResult::NeedRecovery {
                local_sequence: None,
                required_sequence: 1,
            }
        ));

        assert_eq!(decoder.sequence(), None);
        assert_eq!(decoder.state(), None);
    }

    #[test]
    fn invalid_delta_target_does_not_invoke_transformation() {
        let policy = V25Policy {
            enable_zstd: false,
            ..V25Policy::default()
        };

        let mut encoder = ByteStateEncoder::with_policy(SCHEMA, policy)
            .with_wire_version(5)
            .unwrap();

        let mut decoder = ByteStateDecoder::new(SCHEMA);

        let first = vec![b'a'; 4096];
        let mut second = first.clone();
        second[2048] = b'b';

        decoder.apply(encoder.encode(&first).unwrap()).unwrap();

        let valid = encoder.encode(&second).unwrap();

        assert_eq!(valid.kind, PacketKind::Delta);

        let mut invalid = valid.clone();
        invalid.target_hash = Some(fnv1a64(&second) ^ 1);

        let result = decoder.apply_transformed(invalid, |_| -> Result<(), DeltaError> {
            panic!("invalid target invoked transformation");
        });

        assert!(matches!(result, Err(DeltaError::TargetHashMismatch { .. })));

        assert_eq!(decoder.sequence(), Some(1));
        assert_eq!(decoder.state(), Some(first.as_slice()));

        decoder.apply(valid).unwrap();

        assert_eq!(decoder.sequence(), Some(2));
        assert_eq!(decoder.state(), Some(second.as_slice()));
    }
}
