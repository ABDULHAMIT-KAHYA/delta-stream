# DeltaStream Compatibility

This document describes the compatibility behavior of the 0.33.1 release. It is based on the implementation in this
repository, not on a long-term 1.0 stability promise.

## Crate API

DeltaStream is still pre-1.0. Patch releases are expected to preserve
source compatibility for documented public APIs whenever possible.
Minor releases may add APIs and refine compatibility behavior before
1.0, with changes recorded in `CHANGELOG.md`.

The high-level API and existing lower-level calls remain available:

```rust
let packet = publisher.update(&state)?;
let bytes = packet.to_bytes()?;
let packet = delta_stream::Packet::from_bytes(&bytes)?;
let result = subscriber.apply(packet)?;
```

The V5 implementation adds `Packet::target_hash`. External code
constructing packets through struct literals must initialize this field.
Using the provided packet constructors is recommended.

## Wire Format

Legacy synchronization APIs emit wire version `3` by default.
Typed codec synchronization uses V5. Packet readers accept versions `2..=5`.

| Version | Header   | Checksum coverage  | Target integrity | Support                  |
| ------- | -------- | ------------------ | ---------------- | ------------------------ |
| 2       | 46 bytes | Payload            | No               | Read and write           |
| 3       | 46 bytes | Payload            | No               | Read and write (default) |
| 4       | 46 bytes | Header and payload | No               | Read and write (opt-in)  |
| 5       | 54 bytes | Header and payload | Yes              | Read and write (required for typed codecs; opt-in for legacy APIs) |

### Version 4

Version 4 extends CRC32 coverage to the entire packet,
excluding the checksum field itself.

The wire header remains 46 bytes.

### Version 5

Version 5 extends the header by eight bytes to carry a
64-bit target-state hash.

The target hash is included in CRC32 coverage.

Snapshots require the target hash to match the snapshot state hash.
Deltas carry both the required base-state hash and the expected
reconstructed-state hash.

The decoder verifies the reconstructed state before committing
the new state, sequence, or replay tracking information.

A target hash mismatch returns `DeltaError::TargetHashMismatch`.

V5 packets cannot be encoded as older versions without explicitly
removing their target integrity metadata.

### Version Selection

Use `Packet::encode_with_version(version)` for explicit wire encoding.

Packets carrying target integrity metadata use V5 when encoded
through `Packet::encode()` or `Packet::to_bytes()`.

Packets without target integrity metadata use the default V3
unless a version is explicitly selected.

Decoding a legacy packet does not preserve its original wire version
for subsequent default encoding.

Typed publishers can select V5:

```rust
let publisher = Publisher::<MyState>::new()
    .with_wire_version(5)?;
```

Realtime publishers can select V5:

```rust
let publisher = PublisherSession::new(
    transport,
    topics,
    initial_state,
)
.with_wire_version(5)?;
```

The configured session version applies to normal updates,
recovery snapshots, replay packets, and HelloAck responses.

All subscribers sharing a data topic must support the configured
version. Configure the publisher before cloning or publishing.

Changing the encoder wire version after encoding begins is rejected.
Changing the session wire version after sharing its internal state
or publishing is also rejected.

Per-subscriber version selection on a shared topic is not supported.
Subscribers do not enforce the acknowledged version.

## Packet Validation

Packet decoding enforces metadata validation, encoded-packet
size limits, supported protocol versions, and checksum validation.

Logical payload decoding enforces decompressed-payload limits.
Byte-level delta reconstruction also enforces configured output limits.

Validation errors include:

- `DeltaError::ProtocolVersionRange`
- `DeltaError::InvalidPacket`
- `DeltaError::ChecksumMismatch`
- `DeltaError::PacketTooLarge`
- `DeltaError::DecompressedPayloadTooLarge`
- `DeltaError::TargetHashMismatch`

CRC32 and FNV-1a detect accidental corruption and state divergence.
Neither provides cryptographic authentication or protection against
deliberate packet modification.

## Serialization Compatibility

DeltaStream provides the following authoritative synchronization paths:

- Specialized binary serialization for AgentState.
- JSON serialization and field-level deltas for generic DeltaState.
- Format-independent byte synchronization through the byte engines.
- Typed V5 synchronization with `CodecPublisher`, `CodecSubscriber`, and
  `StateCodec<T>` (JSON, optional CBOR and MessagePack, or a custom codec).

Applications can use external serialization formats with the
byte engines by supplying serialized byte buffers.

Typed codec streams require compatible application schema and codec identities.
See [Codecs](CODECS.md) for configuration and deterministic serialization.

The optional state-based CRDT layer uses a separate envelope, not the
authoritative V2–V5 packet protocol. See [CRDT support](CRDT.md).

### Deterministic JSON Serialization

Generic V5 synchronization recursively sorts JSON object keys
before snapshot serialization and state hashing.

This normalizes object ordering, including nested HashMap values,
without changing JSON array ordering.

V2 through V4 retain their existing serialization behavior.

V5 object normalization is not a complete RFC 8785 canonical
JSON implementation.

Collections serialized as unordered arrays, such as HashSet,
and custom serializers must provide deterministic representations.

State types must also preserve their serialized representation
across serialization and deserialization.

## Schema Compatibility

Generic state synchronization uses `DeltaState::SCHEMA_NAME`
to compute a schema hash.

A packet whose schema hash differs from the subscriber state type
is rejected with `DeltaError::SchemaMismatch` unless the advanced
`apply_with_migrations` snapshot path is used.

Deltas require the subscriber to hold the exact base sequence
and matching base-state hash.

If the required sequence or base hash is missing or incompatible,
the subscriber returns `NeedSnapshot` rather than applying an
unsafe delta.

V5 additionally verifies the reconstructed target-state hash.

Snapshot migrations validate the source snapshot before migration.
The source target hash does not authenticate the migrated state.

Recovery snapshots do not automatically bridge arbitrary schema
changes.

## Recovery Semantics

`Publisher::recovery_snapshot` creates an authoritative snapshot
at the publisher's current stream sequence without advancing it.

This lets one lagging subscriber recover without creating a
new sequence gap for healthy subscribers.

Realtime session recovery may use retained delta replay when
the required history is available and replay is smaller than
an authoritative snapshot.

V5 recovery packets preserve target integrity metadata.

## What Is Guaranteed Today

- Existing V2 through V4 wire formats remain supported.
- V3 remains the default for legacy synchronization APIs.
- V5 is opt-in for legacy synchronization and is used by typed codec streams.
- High-level publisher encoding uses the configured wire version.
- Subscriber receive uses the configured decoding limits.
- Malformed envelopes and checksum mismatches are rejected
  before state application.
- Deltas require matching base sequences and base-state hashes.
- V5 delta reconstruction verifies the target hash before commit.
- Rejected packets do not partially commit individual decoder updates.
- Recovery snapshots do not advance the publisher sequence.

## What Is Not Yet Guaranteed

- Cross-language protocol compatibility.
- Long-term wire-format stability across future pre-1.0 releases.
- Automatic schema migration for deltas.
- Deterministic serialization for arbitrary custom serializers.
- Subscriber enforcement of negotiated protocol versions.
- Transport-level transactional publishing.
- Atomic application of an entire buffered replay batch.
- Guaranteed delivery, ordering, authentication, or encryption
  at the transport layer.
- Cryptographic state integrity.
- Formal security-audit coverage.
