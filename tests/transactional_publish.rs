use delta_stream::{
    advanced::{ByteStateDecoder, ByteStateEncoder, FastByteStateEncoder, V25Policy, V30Policy},
    DeltaState, Packet, PacketKind, Publisher, Subscriber, MAX_LOGICAL_PAYLOAD,
};
use serde::{ser::SerializeStruct, Deserialize, Serialize, Serializer};

#[derive(Clone, Debug, PartialEq, Deserialize)]
struct TestState {
    value: u32,
    stable: String,
    #[serde(skip)]
    fail: bool,
}

impl DeltaState for TestState {
    const SCHEMA_NAME: &'static str = "tests/transactional-publish";
}

impl Serialize for TestState {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if self.fail {
            return Err(serde::ser::Error::custom(
                "intentional serialization failure",
            ));
        }

        let mut object = serializer.serialize_struct("TestState", 2)?;
        object.serialize_field("value", &self.value)?;
        object.serialize_field("stable", &self.stable)?;
        object.end()
    }
}

fn state(value: u32, fail: bool) -> TestState {
    TestState {
        value,
        stable: "unchanged data".repeat(128),
        fail,
    }
}

#[test]
fn failed_first_publish_does_not_consume_sequence() {
    let mut publisher = Publisher::<TestState>::builder().compression(false).build();
    assert!(publisher.encode(&state(1, true)).is_err());
    assert_eq!(publisher.sequence(), 0);
    assert_eq!(publisher.last_decision(), None);

    let bytes = publisher.encode(&state(2, false)).unwrap();
    let packet = Packet::from_bytes(&bytes).unwrap();
    assert_eq!(packet.sequence, 1);
    assert_eq!(packet.kind, PacketKind::Snapshot);
}

#[test]
fn failed_update_and_forced_snapshot_preserve_the_delta_chain() {
    let mut publisher = Publisher::<TestState>::builder().compression(false).build();
    let mut subscriber = Subscriber::<TestState>::new();
    let first = publisher.encode(&state(1, false)).unwrap();
    subscriber.receive(&first).unwrap();
    let decision = publisher.last_decision();

    assert!(publisher.encode(&state(2, true)).is_err());
    assert!(publisher.force_snapshot(&state(3, true)).is_err());
    assert_eq!(publisher.sequence(), 1);
    assert_eq!(publisher.last_decision(), decision);

    let next = state(4, false);
    let bytes = publisher.encode(&next).unwrap();
    let packet = Packet::from_bytes(&bytes).unwrap();
    assert_eq!(packet.kind, PacketKind::Delta);
    assert_eq!(packet.sequence, 2);
    assert_eq!(packet.base_sequence, 1);
    subscriber.receive(&bytes).unwrap();
    assert_eq!(subscriber.sequence(), Some(2));
    assert_eq!(subscriber.state(), Some(&next));
}

#[test]
fn oversized_byte_updates_preserve_both_encoders() {
    let oversized = vec![0; MAX_LOGICAL_PAYLOAD + 1];
    let base = vec![5; 1024];
    let mut next = base.clone();
    next[100] = 6;

    let mut encoder = ByteStateEncoder::with_policy(
        "tests/byte",
        V25Policy {
            enable_zstd: false,
            ..Default::default()
        },
    );
    let mut decoder = ByteStateDecoder::new("tests/byte");
    decoder.apply(encoder.encode(&base).unwrap()).unwrap();
    let decision = encoder.last_decision().cloned();
    let tuner = encoder.tuner();
    assert!(encoder.encode(&oversized).is_err());
    assert!(encoder.recovery_snapshot(&oversized).is_err());
    assert_eq!(encoder.sequence(), 1);
    assert_eq!(encoder.last_decision(), decision.as_ref());
    assert_eq!(encoder.tuner(), tuner);
    decoder.apply(encoder.encode(&next).unwrap()).unwrap();
    assert_eq!(decoder.sequence(), Some(2));
    assert_eq!(decoder.state(), Some(next.as_slice()));

    let mut encoder = FastByteStateEncoder::with_policy(
        "tests/fast",
        V30Policy {
            enable_zstd: false,
            ..Default::default()
        },
    );
    let mut decoder = ByteStateDecoder::new("tests/fast");
    decoder.apply(encoder.encode(&base).unwrap()).unwrap();
    let decision = encoder.last_decision().cloned();
    let metrics = encoder.metrics().clone();
    assert!(encoder.encode(&oversized).is_err());
    assert!(encoder.recovery_snapshot(&oversized).is_err());
    assert_eq!(encoder.sequence(), 1);
    assert_eq!(encoder.last_decision(), decision.as_ref());
    assert_eq!(encoder.metrics(), &metrics);
    decoder.apply(encoder.encode(&next).unwrap()).unwrap();
    assert_eq!(decoder.sequence(), Some(2));
    assert_eq!(decoder.state(), Some(next.as_slice()));
}
