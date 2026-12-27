# DeltaStream protocol notes (0.33.1)

DeltaStream supports authoritative snapshot and delta packets using wire
versions 2 through 5. The V25 and V30 byte-state engines remain available;
encoder selection policy can evolve independently of the wire envelope.

## Wire versions

| Version | Header | CRC32 coverage | Target integrity |
| --- | ---: | --- | --- |
| V2 | 46 bytes | Payload | No |
| V3 | 46 bytes | Payload | No |
| V4 | 46 bytes | Header and payload | No |
| V5 | 54 bytes | Header and payload | 64-bit target-state hash |

V3 remains the default for legacy synchronization APIs. V4 and V5 can be
selected explicitly. Typed codec synchronization uses V5.

V4 extends CRC32 coverage to the entire packet excluding the checksum
field. V5 extends the header by eight bytes to carry the target-state hash,
which is also included in CRC32 coverage.

Packets carrying target integrity metadata default to V5 when encoded.
Packets without it default to V3 unless a version is explicitly selected.
See [Compatibility](COMPATIBILITY.md) for version selection rules.

## State-chain rule

A delta is applied only when the receiver's sequence and base hash match
the delta's declared base. Otherwise the receiver requests recovery.
A snapshot is self-contained and can establish or restore state.

V5 additionally checks the expected reconstructed-state hash before
committing state and sequence. A mismatch returns
`DeltaError::TargetHashMismatch`. CRC32 and state hashes detect corruption
and divergence, not deliberate tampering or cryptographic authenticity.

## V30 representation policy

The V30 fast encoder classifies a state transition and shortlists likely
delta families before optional compression. This bounds strategy-search
work instead of brute-forcing every representation on every update.

Supported smart delta families remain Sparse, Ranges, XOR, Splice, and
Chunks. V30 chooses among a shortlist based on change ratio, run count,
resize detection, and recent winners.

## Recovery

Recovery can choose among:

1. Replaying a contiguous retained delta chain.
2. Partial chunk repair when the receiver already has most of the authoritative state.
3. A full snapshot.

The V30 planner compares estimated payload bytes and preserves exact-state
hash validation after partial repair. Recovery snapshots retain the current
publisher sequence. V5 recovery packets preserve target integrity metadata.

## Typed codec synchronization

`CodecPublisher` serializes state using `StateCodec<T>` before adaptive
byte synchronization. `CodecSubscriber` reconstructs bytes, checks
integrity, and deserializes before committing the update. Both endpoints
must agree on the codec identity and application schema.

See [Codecs](CODECS.md).

## CRDT envelopes

The optional CRDT layer exchanges separate full-state envelopes and merges
replica state. It does not use the authoritative packet chain or assume
a shared byte-level base state. See [CRDT support](CRDT.md).

## Resource limits and compatibility

Packet parsing and reconstruction are subject to configured resource limits.
Compatible V2/V3 packets remain readable subject to schema, flags, checksums,
and payload compatibility. For full details see
[Compatibility](COMPATIBILITY.md) and [Security](SECURITY.md).
