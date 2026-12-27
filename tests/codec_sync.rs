use delta_stream::advanced::V30Policy;
use delta_stream::{
    CodecApplyResult, CodecPublisher, CodecSubscriber, DeltaError, JsonCodec, PacketKind,
    StateCodec,
};
use serde::{Deserialize, Serialize};

const SCHEMA: &str = "test-state/v1";

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct TestState {
    counter: u64,
    data: String,
}

#[test]
fn typed_snapshot_roundtrip() {
    let mut publisher = CodecPublisher::<TestState, _>::new(SCHEMA, JsonCodec).unwrap();

    let mut subscriber = CodecSubscriber::<TestState, _>::new(SCHEMA, JsonCodec);

    let state = TestState {
        counter: 1,
        data: "hello".into(),
    };

    let bytes = publisher.encode(&state).unwrap();

    assert_eq!(
        subscriber.receive(&bytes).unwrap(),
        CodecApplyResult::Applied { sequence: 1 }
    );

    assert_eq!(subscriber.state(), Some(&state));
    assert_eq!(subscriber.sequence(), Some(1));
    assert_eq!(publisher.sequence(), 1);
    assert_eq!(publisher.wire_version(), 5);
}

#[test]
fn typed_delta_roundtrip() {
    let policy = V30Policy {
        enable_zstd: false,
        ..V30Policy::default()
    };

    let mut publisher =
        CodecPublisher::<TestState, _>::with_policy(SCHEMA, JsonCodec, policy).unwrap();

    let mut subscriber = CodecSubscriber::<TestState, _>::new(SCHEMA, JsonCodec);

    let mut state = TestState {
        counter: 1,
        data: "a".repeat(8192),
    };

    let first = publisher.update(&state).unwrap();

    assert_eq!(first.kind, PacketKind::Snapshot);
    subscriber.apply(first).unwrap();

    state.counter = 2;

    let second = publisher.update(&state).unwrap();

    assert_eq!(second.kind, PacketKind::Delta);
    assert!(second.target_hash.is_some());

    assert_eq!(
        subscriber.apply(second).unwrap(),
        CodecApplyResult::Applied { sequence: 2 }
    );

    assert_eq!(subscriber.state(), Some(&state));
}

#[test]
fn duplicate_preserves_typed_state() {
    let mut publisher = CodecPublisher::<u64, _>::new(SCHEMA, JsonCodec).unwrap();

    let mut subscriber = CodecSubscriber::<u64, _>::new(SCHEMA, JsonCodec);

    let packet = publisher.encode(&42).unwrap();

    subscriber.receive(&packet).unwrap();

    assert_eq!(
        subscriber.receive(&packet).unwrap(),
        CodecApplyResult::Duplicate { sequence: 1 }
    );

    assert_eq!(subscriber.state(), Some(&42));
    assert_eq!(subscriber.sequence(), Some(1));
}

#[test]
fn schema_mismatch_preserves_empty_state() {
    let mut publisher = CodecPublisher::<u64, _>::new("schema-a/v1", JsonCodec).unwrap();

    let mut subscriber = CodecSubscriber::<u64, _>::new("schema-b/v1", JsonCodec);

    let packet = publisher.encode(&42).unwrap();

    assert!(matches!(
        subscriber.receive(&packet),
        Err(DeltaError::SchemaMismatch { .. })
    ));

    assert_eq!(subscriber.state(), None);
    assert_eq!(subscriber.sequence(), None);
}

#[test]
fn missing_target_integrity_is_rejected() {
    let mut publisher = CodecPublisher::<u64, _>::new(SCHEMA, JsonCodec).unwrap();

    let mut subscriber = CodecSubscriber::<u64, _>::new(SCHEMA, JsonCodec);

    let mut packet = publisher.update(&42).unwrap();
    packet.target_hash = None;

    assert!(matches!(
        subscriber.apply(packet),
        Err(DeltaError::InvalidPacket(_))
    ));

    assert_eq!(subscriber.state(), None);
    assert_eq!(subscriber.sequence(), None);
}

#[test]
fn reset_clears_typed_state() {
    let mut publisher = CodecPublisher::<u64, _>::new(SCHEMA, JsonCodec).unwrap();

    let mut subscriber = CodecSubscriber::<u64, _>::new(SCHEMA, JsonCodec);

    let packet = publisher.encode(&42).unwrap();

    subscriber.receive(&packet).unwrap();
    subscriber.reset();

    assert_eq!(subscriber.state(), None);
    assert_eq!(subscriber.sequence(), None);

    subscriber.receive(&packet).unwrap();

    assert_eq!(subscriber.state(), Some(&42));
    assert_eq!(subscriber.sequence(), Some(1));
}

// Intentionally implements neither Serde nor Clone.
#[derive(Debug, PartialEq, Eq)]
struct NativeState(u64);

struct NativeCodec;

impl StateCodec<NativeState> for NativeCodec {
    const CODEC_ID: &'static str = "test/native-u64-le/v1";

    fn encode(&self, state: &NativeState) -> Result<Vec<u8>, DeltaError> {
        Ok(state.0.to_le_bytes().to_vec())
    }

    fn decode(&self, bytes: &[u8]) -> Result<NativeState, DeltaError> {
        let raw: [u8; 8] = bytes
            .try_into()
            .map_err(|_| DeltaError::InvalidState("invalid native state length"))?;

        Ok(NativeState(u64::from_le_bytes(raw)))
    }
}

#[test]
fn custom_codec_requires_neither_serde_nor_clone() {
    let mut publisher = CodecPublisher::<NativeState, _>::new(SCHEMA, NativeCodec).unwrap();

    let mut subscriber = CodecSubscriber::<NativeState, _>::new(SCHEMA, NativeCodec);

    let bytes = publisher.encode(&NativeState(12345)).unwrap();

    subscriber.receive(&bytes).unwrap();

    assert_eq!(subscriber.state(), Some(&NativeState(12345)));
    assert_eq!(subscriber.sequence(), Some(1));
}

#[test]
fn different_codec_identity_is_rejected() {
    let mut publisher = CodecPublisher::<NativeState, _>::new(SCHEMA, NativeCodec).unwrap();

    let mut subscriber = CodecSubscriber::<u64, _>::new(SCHEMA, JsonCodec);

    let bytes = publisher.encode(&NativeState(42)).unwrap();

    assert!(matches!(
        subscriber.receive(&bytes),
        Err(DeltaError::SchemaMismatch { .. })
    ));

    assert_eq!(subscriber.state(), None);
    assert_eq!(subscriber.sequence(), None);
}
#[test]
fn recovery_before_first_update_is_rejected() {
    let publisher = CodecPublisher::<u64, _>::new(SCHEMA, JsonCodec).unwrap();

    assert!(matches!(
        publisher.recovery_snapshot(),
        Err(DeltaError::InvalidState(_))
    ));

    assert_eq!(publisher.sequence(), 0);
}

#[test]
fn recovery_restores_committed_state_without_advancing_sequence() {
    let policy = V30Policy {
        enable_zstd: false,
        ..V30Policy::default()
    };

    let mut publisher =
        CodecPublisher::<TestState, _>::with_policy(SCHEMA, JsonCodec, policy).unwrap();

    let mut subscriber = CodecSubscriber::<TestState, _>::new(SCHEMA, JsonCodec);

    let mut state = TestState {
        counter: 1,
        data: "a".repeat(8192),
    };

    subscriber.apply(publisher.update(&state).unwrap()).unwrap();

    // Simulate a lost update.
    state.counter = 2;
    publisher.update(&state).unwrap();

    state.counter = 3;
    let third = publisher.update(&state).unwrap();

    assert_eq!(third.kind, PacketKind::Delta);

    assert_eq!(
        subscriber.apply(third).unwrap(),
        CodecApplyResult::NeedRecovery {
            local_sequence: Some(1),
            required_sequence: 2,
        }
    );

    assert_eq!(subscriber.sequence(), Some(1));

    let encoded_packets = publisher.metrics().encoded_packets;

    let recovery = publisher.recovery_bytes().unwrap();

    assert_eq!(
        subscriber.receive(&recovery).unwrap(),
        CodecApplyResult::Applied { sequence: 3 }
    );

    assert_eq!(subscriber.state(), Some(&state));
    assert_eq!(publisher.sequence(), 3);
    assert_eq!(publisher.metrics().encoded_packets, encoded_packets);

    // Normal synchronization resumes after recovery.
    state.counter = 4;

    assert_eq!(
        subscriber
            .receive(&publisher.encode(&state).unwrap())
            .unwrap(),
        CodecApplyResult::Applied { sequence: 4 }
    );

    assert_eq!(subscriber.state(), Some(&state));
}
mod codec_failure_tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };

    #[derive(Debug, PartialEq, Eq)]
    struct RawState(Vec<u8>);

    #[derive(Clone, Default)]
    struct ControlledCodec {
        fail_encode: Arc<AtomicBool>,
        fail_decode: Arc<AtomicBool>,
    }

    impl StateCodec<RawState> for ControlledCodec {
        const CODEC_ID: &'static str = "test/controlled-raw/v1";

        fn encode(&self, state: &RawState) -> Result<Vec<u8>, DeltaError> {
            if self.fail_encode.load(Ordering::Relaxed) {
                return Err(DeltaError::Codec {
                    codec: Self::CODEC_ID,
                    message: "injected serialization failure".into(),
                });
            }

            Ok(state.0.clone())
        }

        fn decode(&self, bytes: &[u8]) -> Result<RawState, DeltaError> {
            if self.fail_decode.load(Ordering::Relaxed) {
                return Err(DeltaError::Codec {
                    codec: Self::CODEC_ID,
                    message: "injected deserialization failure".into(),
                });
            }

            Ok(RawState(bytes.to_vec()))
        }
    }

    fn policy() -> V30Policy {
        V30Policy {
            enable_zstd: false,
            ..V30Policy::default()
        }
    }

    #[test]
    fn serialization_failure_preserves_committed_state() {
        let codec = ControlledCodec::default();

        let mut publisher =
            CodecPublisher::<RawState, _>::with_policy(SCHEMA, codec.clone(), policy()).unwrap();

        let first = RawState(vec![b'a'; 8192]);

        publisher.update(&first).unwrap();

        let recovery_before = publisher.recovery_bytes().unwrap();
        let decision_before = publisher.last_decision().cloned();
        let packets_before = publisher.metrics().encoded_packets;
        let input_before = publisher.metrics().input_bytes;
        let output_before = publisher.metrics().output_bytes;

        let mut second = RawState(first.0.clone());
        second.0[100] = b'b';

        codec.fail_encode.store(true, Ordering::Relaxed);

        assert!(matches!(
            publisher.update(&second),
            Err(DeltaError::Codec { .. })
        ));

        assert_eq!(publisher.sequence(), 1);
        assert_eq!(publisher.metrics().encoded_packets, packets_before);
        assert_eq!(publisher.metrics().input_bytes, input_before);
        assert_eq!(publisher.metrics().output_bytes, output_before);
        assert_eq!(publisher.last_decision(), decision_before.as_ref());
        assert_eq!(publisher.recovery_bytes().unwrap(), recovery_before);

        codec.fail_encode.store(false, Ordering::Relaxed);

        let packet = publisher.update(&second).unwrap();

        assert_eq!(packet.sequence, 2);
        assert_eq!(packet.kind, PacketKind::Delta);
        assert_eq!(publisher.sequence(), 2);
    }

    #[test]
    fn initial_deserialization_failure_preserves_empty_state() {
        let codec = ControlledCodec::default();

        let mut publisher =
            CodecPublisher::<RawState, _>::new(SCHEMA, ControlledCodec::default()).unwrap();

        let mut subscriber = CodecSubscriber::<RawState, _>::new(SCHEMA, codec.clone());

        let state = RawState(vec![b'a'; 8192]);
        let packet = publisher.update(&state).unwrap();

        codec.fail_decode.store(true, Ordering::Relaxed);

        assert!(matches!(
            subscriber.apply(packet.clone()),
            Err(DeltaError::Codec { .. })
        ));

        assert_eq!(subscriber.sequence(), None);
        assert_eq!(subscriber.state(), None);

        codec.fail_decode.store(false, Ordering::Relaxed);

        assert_eq!(
            subscriber.apply(packet).unwrap(),
            CodecApplyResult::Applied { sequence: 1 }
        );

        assert_eq!(subscriber.state(), Some(&state));
    }

    #[test]
    fn delta_deserialization_failure_preserves_base_state() {
        let codec = ControlledCodec::default();

        let mut publisher = CodecPublisher::<RawState, _>::with_policy(
            SCHEMA,
            ControlledCodec::default(),
            policy(),
        )
        .unwrap();

        let mut subscriber = CodecSubscriber::<RawState, _>::new(SCHEMA, codec.clone());

        let first = RawState(vec![b'a'; 8192]);

        subscriber.apply(publisher.update(&first).unwrap()).unwrap();

        let mut second = RawState(first.0.clone());
        second.0[100] = b'b';

        let packet = publisher.update(&second).unwrap();

        assert_eq!(packet.kind, PacketKind::Delta);
        assert!(packet.target_hash.is_some());

        codec.fail_decode.store(true, Ordering::Relaxed);

        assert!(matches!(
            subscriber.apply(packet.clone()),
            Err(DeltaError::Codec { .. })
        ));

        assert_eq!(subscriber.sequence(), Some(1));
        assert_eq!(subscriber.state(), Some(&first));

        codec.fail_decode.store(false, Ordering::Relaxed);

        // Retry the exact same packet.
        assert_eq!(
            subscriber.apply(packet).unwrap(),
            CodecApplyResult::Applied { sequence: 2 }
        );

        assert_eq!(subscriber.state(), Some(&second));

        // Verify that subsequent deltas still work.
        let mut third = RawState(second.0.clone());
        third.0[200] = b'c';

        let packet = publisher.update(&third).unwrap();

        assert_eq!(packet.kind, PacketKind::Delta);

        assert_eq!(
            subscriber.apply(packet).unwrap(),
            CodecApplyResult::Applied { sequence: 3 }
        );

        assert_eq!(subscriber.state(), Some(&third));
    }
}
mod resource_limit_tests {
    use delta_stream::{
        CodecPublisher, CodecSubscriber, DecodeConfig, DeltaError, JsonCodec, Packet,
    };

    #[test]
    fn oversized_wire_packet_preserves_empty_state() {
        let schema = "bounded/codec/v1";

        let mut publisher = CodecPublisher::<u64, _>::new(schema, JsonCodec).unwrap();

        let mut subscriber = CodecSubscriber::<u64, _>::with_decode_config(
            schema,
            JsonCodec,
            DecodeConfig {
                max_packet_bytes: 54,
                max_decompressed_bytes: 1024,
            },
        );

        let packet = publisher.update(&42).unwrap();

        assert!(matches!(
            subscriber.apply(packet),
            Err(DeltaError::PacketTooLarge { .. })
        ));

        assert_eq!(subscriber.sequence(), None);
        assert_eq!(subscriber.state(), None);
    }

    #[test]
    fn oversized_delta_preserves_committed_state() {
        let schema = "bounded/codec/v1";

        let mut publisher = CodecPublisher::<u64, _>::new(schema, JsonCodec).unwrap();

        let mut subscriber = CodecSubscriber::<u64, _>::with_decode_config(
            schema,
            JsonCodec,
            DecodeConfig {
                max_packet_bytes: 1024,
                max_decompressed_bytes: 8,
            },
        );

        let first = publisher.update(&42).unwrap();

        let base_hash = first.base_hash;
        let schema_hash = first.schema_hash;

        subscriber.apply(first).unwrap();

        let oversized =
            Packet::delta(2, 1, base_hash, schema_hash, vec![5, 9, 1, 0]).with_target_hash(0);

        assert!(matches!(
            subscriber.apply(oversized),
            Err(DeltaError::ResourceLimit(_))
        ));

        assert_eq!(subscriber.sequence(), Some(1));
        assert_eq!(subscriber.state(), Some(&42));

        let valid = publisher.update(&43).unwrap();

        subscriber.apply(valid).unwrap();

        assert_eq!(subscriber.sequence(), Some(2));
        assert_eq!(subscriber.state(), Some(&43));
    }
}
mod builder_tests {
    use super::*;

    #[test]
    fn builder_creates_v5_publisher() {
        let publisher = CodecPublisher::<TestState, _>::builder(SCHEMA, JsonCodec)
            .build()
            .unwrap();

        assert_eq!(publisher.wire_version(), 5);
        assert_eq!(publisher.sequence(), 0);
    }

    #[test]
    fn builder_disables_compression() {
        let mut publisher = CodecPublisher::<TestState, _>::builder(SCHEMA, JsonCodec)
            .compression(false)
            .build()
            .unwrap();

        let state = TestState {
            counter: 1,
            data: "a".repeat(8192),
        };

        let packet = publisher.update(&state).unwrap();

        assert!(!packet.is_compressed());
        assert!(packet.target_hash.is_some());
    }

    #[cfg(feature = "zstd-compression")]
    #[test]
    fn builder_enables_compression() {
        let mut publisher = CodecPublisher::<TestState, _>::builder(SCHEMA, JsonCodec)
            .compression(true)
            .zstd_level(3)
            .build()
            .unwrap();

        let state = TestState {
            counter: 1,
            data: "a".repeat(8192),
        };

        let packet = publisher.update(&state).unwrap();

        assert!(packet.is_compressed());
    }

    #[test]
    fn builder_accepts_explicit_policy() {
        let policy = V30Policy {
            enable_zstd: false,
            ..V30Policy::default()
        };

        let mut publisher = CodecPublisher::<TestState, _>::builder(SCHEMA, JsonCodec)
            .adaptive_policy(policy)
            .build()
            .unwrap();

        let mut subscriber = CodecSubscriber::<TestState, _>::new(SCHEMA, JsonCodec);

        let state = TestState {
            counter: 1,
            data: "a".repeat(8192),
        };

        let packet = publisher.update(&state).unwrap();

        assert!(!packet.is_compressed());

        assert_eq!(
            subscriber.apply(packet).unwrap(),
            CodecApplyResult::Applied { sequence: 1 }
        );

        assert_eq!(subscriber.state(), Some(&state));
    }
}
