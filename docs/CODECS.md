# Pluggable Serialization

In DeltaStream 0.33.1, explicit serialization codecs operate independently
of its state synchronization engine.

Application state is serialized into bytes before adaptive snapshot
and delta selection. On the receiver, reconstructed bytes are
validated and deserialized before synchronized state is committed.

## Supported codecs

| Codec            | Cargo feature    | Format      |
| ---------------- | ---------------- | ----------- |
| JsonCodec        | Always available | JSON        |
| CborCodec        | codec-cbor       | CBOR        |
| MessagePackCodec | codec-msgpack    | MessagePack |

Enable all optional codecs with `all-codecs`. The `full` feature also enables them; CRDT replication is separately opt-in with `crdt`.

## Installation

```toml
[dependencies]
delta-stream = { version = "0.33.1", features = ["codec-cbor"] }
serde = { version = "1", features = ["derive"] }
```

## Quick start

```rust
use delta_stream::{
    CborCodec, CodecPublisher, CodecSubscriber, DeltaError,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct GameState {
    x: i32,
    hp: u16,
}

fn main() -> Result<(), DeltaError> {
    let mut publisher =
        CodecPublisher::<GameState, _>::builder(
            "game-state/v1",
            CborCodec,
        )
        .compression(true)
        .zstd_level(3)
        .build()?;

    let mut subscriber =
        CodecSubscriber::<GameState, _>::new(
            "game-state/v1",
            CborCodec,
        );

    let state = GameState { x: 10, hp: 100 };

    let bytes = publisher.encode(&state)?;

    subscriber.receive(&bytes)?;

    assert_eq!(subscriber.state(), Some(&state));

    Ok(())
}
```

## Synchronization architecture

```text
Application state
    -> StateCodec::encode
    -> Serialized state
    -> Adaptive byte synchronization
    -> V5 packet
    -> Transport
    -> Packet validation
    -> State reconstruction
    -> Target integrity validation
    -> StateCodec::decode
    -> Committed application state
```

## Custom codecs

Applications can implement `StateCodec<T>` for their own
serialization formats.

Custom codecs do not require application states to implement
Serde, Clone, or DeltaState.

Every codec must define a stable, versioned `CODEC_ID`.

Incompatible serialization changes require a new codec identity.

## Stream compatibility

Codec-based streams use wire protocol V5.

Publishers and subscribers must agree on:

- Application schema identity.
- Codec identity and version.
- Compatible application state representations.

Codec-based streams are separate from the legacy structured
JSON synchronization API.

The existing `Publisher` and `Subscriber` APIs remain available and retain V3 as their default wire version. See [Compatibility](COMPATIBILITY.md) for version selection and [Protocol](PROTOCOL.md) for integrity semantics.

CodecPublisherBuilder uses V30Policy rather than AdaptivePolicy.
These policies have different candidate-selection semantics.

## Deterministic serialization

Stable serialized bytes improve delta efficiency and state identity.

JsonCodec recursively sorts JSON object keys while preserving
array ordering. It is not a complete RFC 8785 implementation.

CBOR and MessagePack serialize directly through Serde.

Their map ordering depends on application serialization behavior.
Applications requiring deterministic map ordering should use
ordered collections such as BTreeMap.

## Failure atomicity

Serialization failures do not advance the publisher sequence
or commit a new encoder state.

Deserialization failures do not replace committed subscriber
state or advance its sequence.

Recovery snapshots are generated from the last committed
serialized state without advancing the publisher sequence.

## Resource protection

Codec subscribers support configurable DecodeConfig limits.

Protection includes:

- Maximum packet size.
- Maximum decompressed payload size.
- Maximum reconstructed state size.
- Built-in codec recursion protection.
- Rejection of malformed and trailing serialized input.

CBOR and MessagePack use an explicit recursion budget of 128.
JSON uses serde_json's default recursion protection.

These protections do not establish a universal allocation or
execution-time budget for arbitrary deserializers.

Custom codecs remain responsible for their own resource usage.
Publisher serialization may allocate before encoded size
limits are enforced.

## Integrity and security

V5 packets provide packet integrity and reconstructed-state
integrity validation.

CRC and state hashes are not cryptographic authentication.

Applications requiring authentication, confidentiality,
or protection against malicious peers must use appropriate
security mechanisms.

## Recovery

Use `CodecPublisher::recovery_snapshot()` or
`CodecPublisher::recovery_bytes()` to recover subscribers.

Recovery uses the last committed serialized state.

Recovery before the first successful update returns an error.

## Transport independence

Codec-based packets can be carried by any byte-capable
transport.

Serialization and synchronization do not require a specific
network protocol or messaging provider.

Transport delivery guarantees remain the responsibility
of the integration.
