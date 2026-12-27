# Optional CRDT Support

DeltaStream 0.33.0 supports two independent synchronization models. CRDT
replication is disabled by default and enabled explicitly:

```toml
[dependencies]
delta-stream = { version = "0.33.0", features = ["crdt"] }
```

The `full` feature does not enable `crdt`; use both flags if needed.

Authoritative synchronization keeps one writer in charge of ordered state updates:

```text
Application
    |
Publisher / Subscriber
    |
DeltaStream snapshot, delta and recovery
    |
PubNub / WebSocket / TCP / QUIC
```

CRDT replication lets multiple replicas update mergeable values independently:

```text
Application
    |
CRDT merge logic
    |
DeltaStream envelope / encoding / compression
    |
PubNub / WebSocket / TCP / QUIC
```

The models can be used in the same application, but their bytes and assumptions are separate. Do not apply ordinary authoritative binary deltas to CRDT replicas with unrelated base states.

## State-Based Merge Model

The `Crdt` trait exposes:

```rust
pub trait Crdt {
    fn merge(&mut self, other: &Self) -> bool;
}
```

Implementations must make merge idempotent, commutative, and associative. Duplicate and reordered CRDT state messages are safe; eventual delivery is still required for convergence.

DeltaStream handles serialization, optional compression, bounded decoding, controlled errors, and transport-independent bytes. PubNub, WebSocket, TCP, QUIC, files, or IPC only deliver bytes. Replica identities must be unique and stable, and applications are responsible for maintaining valid replica histories. CRDT convergence does not depend on a central database, broker ordering, or server-side conflict resolution.

## Supported Types

- `GCounter`: grow-only counter with per-replica components.
- `PNCounter`: positive-negative counter built from two `GCounter` values.
- `LwwRegister<T>`: last-write-wins register ordered by application-supplied `(timestamp, replica_id)`. Timestamps are not wall-clock-safe by themselves.
- `OrSet<T>`: observed-remove set for `T: Clone + Ord`.
- `OrMap<K, V>`: observed-remove map for `K: Clone + Ord` and nested `V: Crdt + Clone`.

DeltaStream does not claim arbitrary Rust structs are CRDT-safe. Values need explicit CRDT semantics.

## OR-Set

`OrSet<T>` assigns a unique dot `(replica_id, counter)` to every add. Remove records only dots observed locally for that value.

This means:

- concurrent additions survive an unrelated remove;
- remove then re-add works because the re-add receives a new dot;
- duplicate and reordered state merges are safe;
- merge is idempotent, commutative, and associative for valid replica histories;
- tombstones are retained, so state grows with removals until a future compaction strategy exists.

## OR-Map

`OrMap<K, V>` uses observed-remove presence dots for keys. Values must themselves implement `Crdt`.

Semantics:

- concurrent inserts of the same key keep the key present and merge the nested values;
- concurrent inserts of different keys both survive;
- remove tombstones key-presence dots observed locally;
- a concurrent insert with an unobserved dot survives a remove;
- updates through `get_mut` modify the nested CRDT but do not create new key-presence dots, so a remove of the observed key presence removes that key;
- remove then re-add works by creating a new presence dot;
- tombstones are retained and state can grow.

## Envelopes And Replicas

`CrdtEnvelope<T>` carries a `source` replica id, `message_id`, and `CrdtPayload<T>`. The only payload today is `FullState(T)`. `CrdtPayload` is non-exhaustive so native delta-CRDT payloads can be added later without using unsafe byte-level shortcuts.

`CrdtReplica<T>` keeps a local replica id, CRDT state, and checked message id counter. It contains no networking code. The common workflow is:

```rust
use delta_stream::crdt::{
    decode_crdt_envelope, encode_crdt_envelope, CrdtDecodeConfig, CrdtReplica, GCounter,
    ReplicaId,
};

# fn main() -> Result<(), delta_stream::crdt::CrdtError> {
let replica_a = ReplicaId::new("a")?;
let replica_b = ReplicaId::new("b")?;
let mut a = CrdtReplica::new(replica_a.clone(), GCounter::new());
let mut b = CrdtReplica::new(replica_b.clone(), GCounter::new());

a.state_mut().increment(&replica_a, 1)?;
let bytes = encode_crdt_envelope(&a.make_envelope()?)?;
let envelope = decode_crdt_envelope(&bytes, CrdtDecodeConfig::default())?;
b.merge_envelope(&envelope)?;
# Ok(())
# }
```

Self-delivery, duplicate delivery, and reordered delivery remain safe through CRDT idempotency. `message_id` is metadata for applications and duplicate filters; convergence does not require ordered broker delivery.

## Compression

`encode_crdt_envelope` writes an uncompressed CRDT envelope. `encode_crdt_envelope_with_config` can use `CrdtCompression::Zstd` when the `zstd-compression` feature is enabled. Decoding enforces `CrdtDecodeConfig::max_encoded_bytes` before parsing and uses the same limit as the decompressed payload cap for compressed envelopes, rejecting decompression bombs with controlled errors.

CRDT envelope compression does not route through `Publisher` or `Subscriber`, does not use authoritative sequence numbers, and does not assume a shared base state.

## PubNub

The PubNub example uses a separate `delta-stream-crdt-demo` channel and treats PubNub as a byte-delivery layer. Each process owns a logical replica, publishes encoded CRDT envelopes, decodes received envelopes, and merges local state. There is no central database or server-side conflict resolution.

```powershell
$env:PUBNUB_PUBLISH_KEY = "..."
$env:PUBNUB_SUBSCRIBE_KEY = "..."
$env:DELTA_STREAM_CRDT_REPLICA = "replica-a"
$env:DELTA_STREAM_CRDT_PEER = "replica-b"
cargo run --example crdt_pubnub --features "crdt pubnub-transport"
```

Run another process with the replica and peer values swapped.

## Local examples

```bash
cargo run --example crdt_counter --features crdt
cargo run --example crdt_register --features crdt
cargo run --example crdt_orset --features crdt
cargo run --example crdt_ormap --features crdt
cargo run --example crdt_replica_exchange --features crdt
```

## Limitations

This feature does not provide collaborative text CRDTs, arbitrary-struct CRDT safety, causal tombstone collection, transport delivery guarantees, authentication, encryption, persistence, or a security audit. Native delta-CRDT support is prepared at the API level through `DeltaCrdt`, but existing CRDTs only send full state until mathematically correct deltas are implemented.
