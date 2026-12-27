use std::collections::HashMap;

use delta_stream::{JsonCodec, StateCodec};
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct TestState {
    counter: u64,
    label: String,
}

#[test]
fn json_codec_roundtrips() {
    let codec = JsonCodec;

    let state = TestState {
        counter: 42,
        label: "delta-stream".into(),
    };

    let bytes = codec.encode(&state).unwrap();
    let decoded: TestState = codec.decode(&bytes).unwrap();

    assert_eq!(decoded, state);
}

#[test]
fn json_codec_has_stable_object_ordering() {
    let codec = JsonCodec;

    let mut first = HashMap::<String, u64>::new();
    first.insert("z".to_string(), 10);
    first.insert("a".to_string(), 20);

    let mut second = HashMap::<String, u64>::new();
    second.insert("a".to_string(), 20);
    second.insert("z".to_string(), 10);

    let first_bytes = codec.encode(&first).unwrap();
    let second_bytes = codec.encode(&second).unwrap();

    assert_eq!(first_bytes, second_bytes);
    assert_eq!(first_bytes.as_slice(), br#"{"a":20,"z":10}"#);

    let decoded: HashMap<String, u64> = codec.decode(&first_bytes).unwrap();

    assert_eq!(decoded, first);
}

#[test]
fn json_codec_rejects_malformed_input() {
    let codec = JsonCodec;

    let result: Result<TestState, _> = codec.decode(b"{invalid-json");

    assert!(result.is_err());
}

#[test]
fn json_codec_supports_non_object_states() {
    let codec = JsonCodec;
    let state = vec![10u64, 20, 30];

    let bytes = codec.encode(&state).unwrap();
    let decoded: Vec<u64> = codec.decode(&bytes).unwrap();

    assert_eq!(decoded, state);
}

#[test]
fn json_codec_has_versioned_identity() {
    assert_eq!(
        <JsonCodec as StateCodec<TestState>>::CODEC_ID,
        "delta-stream/json/sorted-objects/v1"
    );
}
#[cfg(any(feature = "codec-cbor", feature = "codec-msgpack"))]
mod binary_codecs {
    use delta_stream::advanced::V30Policy;
    use delta_stream::{
        CodecApplyResult, CodecPublisher, CodecSubscriber, DeltaError, PacketKind, StateCodec,
    };
    use serde::{Deserialize, Serialize};
    use std::collections::BTreeMap;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct BinaryState {
        counter: u64,
        label: String,
        values: Vec<i32>,
        metadata: BTreeMap<u32, String>,
        optional: Option<String>,
    }

    fn sample_state() -> BinaryState {
        BinaryState {
            counter: u64::MAX,
            label: "delta-stream".into(),
            values: vec![-100, 0, 100],
            metadata: BTreeMap::from([(1, "first".into()), (2, "second".into())]),
            optional: None,
        }
    }

    fn verify_roundtrip<C: StateCodec<BinaryState>>(codec: C) {
        let state = sample_state();
        let bytes = codec.encode(&state).unwrap();

        assert!(!bytes.is_empty());
        assert_eq!(codec.decode(&bytes).unwrap(), state);
    }

    fn verify_malformed<C: StateCodec<BinaryState>>(codec: C) {
        assert!(matches!(codec.decode(&[]), Err(DeltaError::Codec { .. })));
    }

    fn verify_truncated<C: StateCodec<BinaryState>>(codec: C) {
        let mut bytes = codec.encode(&sample_state()).unwrap();
        bytes.pop();

        assert!(matches!(
            codec.decode(&bytes),
            Err(DeltaError::Codec { .. })
        ));
    }

    fn verify_trailing_bytes<C: StateCodec<BinaryState>>(codec: C) {
        let mut bytes = codec.encode(&sample_state()).unwrap();
        bytes.extend_from_slice(&[0, 0, 0]);

        assert!(matches!(
            codec.decode(&bytes),
            Err(DeltaError::Codec { .. })
        ));
    }

    fn verify_synchronization<C>(codec: C)
    where
        C: StateCodec<BinaryState> + Copy,
    {
        let policy = V30Policy {
            enable_zstd: false,
            ..V30Policy::default()
        };

        let mut publisher =
            CodecPublisher::<BinaryState, _>::with_policy("binary-state/v1", codec, policy)
                .unwrap();

        let mut subscriber = CodecSubscriber::<BinaryState, _>::new("binary-state/v1", codec);

        let mut state = sample_state();
        state.label = "a".repeat(8192);

        let first = publisher.update(&state).unwrap();

        assert_eq!(first.kind, PacketKind::Snapshot);

        assert_eq!(
            subscriber.apply(first).unwrap(),
            CodecApplyResult::Applied { sequence: 1 }
        );

        assert_eq!(subscriber.state(), Some(&state));

        state.counter -= 1;

        let second = publisher.update(&state).unwrap();

        assert_eq!(second.kind, PacketKind::Delta);
        assert!(second.target_hash.is_some());

        assert_eq!(
            subscriber.apply(second).unwrap(),
            CodecApplyResult::Applied { sequence: 2 }
        );

        assert_eq!(subscriber.state(), Some(&state));

        // Recover a fresh subscriber from committed bytes.
        let mut recovered = CodecSubscriber::<BinaryState, _>::new("binary-state/v1", codec);

        let recovery = publisher.recovery_bytes().unwrap();

        assert_eq!(
            recovered.receive(&recovery).unwrap(),
            CodecApplyResult::Applied { sequence: 2 }
        );

        assert_eq!(recovered.state(), Some(&state));
        assert_eq!(publisher.sequence(), 2);
    }

    #[cfg(feature = "codec-cbor")]
    mod cbor {
        use super::*;
        use delta_stream::CborCodec;

        #[test]
        fn roundtrip() {
            verify_roundtrip(CborCodec);
        }

        #[test]
        fn rejects_malformed_input() {
            verify_malformed(CborCodec);
        }

        #[test]
        fn rejects_truncated_input() {
            verify_truncated(CborCodec);
        }

        #[test]
        fn rejects_trailing_bytes() {
            verify_trailing_bytes(CborCodec);
        }

        #[test]
        fn snapshot_delta_and_recovery() {
            verify_synchronization(CborCodec);
        }
    }

    #[cfg(feature = "codec-msgpack")]
    mod msgpack {
        use super::*;
        use delta_stream::MessagePackCodec;

        #[test]
        fn roundtrip() {
            verify_roundtrip(MessagePackCodec);
        }

        #[test]
        fn rejects_malformed_input() {
            verify_malformed(MessagePackCodec);
        }

        #[test]
        fn rejects_truncated_input() {
            verify_truncated(MessagePackCodec);
        }

        #[test]
        fn rejects_trailing_bytes() {
            verify_trailing_bytes(MessagePackCodec);
        }

        #[test]
        fn snapshot_delta_and_recovery() {
            verify_synchronization(MessagePackCodec);
        }
    }
}
mod resource_limit_tests {
    use delta_stream::{JsonCodec, StateCodec};
    use serde_json::Value;

    #[test]
    fn json_rejects_excessive_nesting() {
        let input = format!("{}0{}", "[".repeat(256), "]".repeat(256));

        let result: Result<Value, _> = JsonCodec.decode(input.as_bytes());

        assert!(result.is_err());
    }

    #[cfg(feature = "codec-cbor")]
    #[test]
    fn cbor_rejects_excessive_nesting() {
        use delta_stream::CborCodec;

        let mut input = vec![0x81; 256];
        input.push(0x00);

        let result: Result<Value, _> = CborCodec.decode(&input);

        assert!(result.is_err());
    }

    #[cfg(feature = "codec-cbor")]
    #[test]
    fn cbor_rejects_truncated_large_collection() {
        use delta_stream::CborCodec;

        let input = [0x9a, 0xff, 0xff, 0xff, 0xff];

        let result: Result<Vec<u8>, _> = CborCodec.decode(&input);

        assert!(result.is_err());
    }

    #[cfg(feature = "codec-msgpack")]
    #[test]
    fn msgpack_rejects_excessive_nesting() {
        use delta_stream::MessagePackCodec;

        let mut input = vec![0x91; 256];
        input.push(0x00);

        let result: Result<Value, _> = MessagePackCodec.decode(&input);

        assert!(result.is_err());
    }

    #[cfg(feature = "codec-msgpack")]
    #[test]
    fn msgpack_rejects_truncated_large_collection() {
        use delta_stream::MessagePackCodec;

        let input = [0xdd, 0xff, 0xff, 0xff, 0xff];

        let result: Result<Vec<u8>, _> = MessagePackCodec.decode(&input);

        assert!(result.is_err());
    }
}
