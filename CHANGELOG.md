# Changelog

All notable changes to DeltaStream are documented in this file.

## [0.33.1] - 2026-12-27

### Documentation

- Expanded crate-level API documentation.
- Added tested typed codec and CRDT replication examples.
- Documented wire compatibility, integrity, recovery, runtime limits, and Cargo features.
- Improved README presentation and documentation navigation.

### Fixed

- Removed feature-specific compiler warnings in CRDT envelope encoding.
- Corrected conditional compression imports in CRDT tests and benchmarks.

No intended changes to public API signatures, wire formats, or synchronization behavior.


## [0.33.0] - 2026-12-27

### Added

#### CRDT Replication

- Optional state-based CRDT replication behind the `crdt` feature.
- `Dot`, `OrSet`, and `OrMap` APIs for replicated collection state.
- `CrdtEnvelope` and `CrdtReplica` APIs for explicit replica state exchange.
- Future-facing `DeltaCrdt` interface.
- CRDT envelope encoding with optional zstd compression.
- Independent CRDT replication outside the authoritative Publisher/Subscriber packet protocol.
- OR-Set, OR-Map, local replica exchange, and PubNub CRDT examples.
- Deterministic tests, property-based tests, fault simulations, and benchmarks for CRDT operations.

#### Serialization and Codecs

- Pluggable `StateCodec<T>` serialization interface.
- JSON codec support.
- Optional CBOR serialization behind the `codec-cbor` feature.
- Optional MessagePack serialization behind the `codec-msgpack` feature.
- `all-codecs` feature for enabling both optional codecs.
- Typed `CodecPublisher` and `CodecSubscriber` synchronization APIs.
- Serialization and codec synchronization benchmarks.

#### Protocol and Integrity

- Wire V4 header and payload integrity validation.
- Wire V5 reconstructed-state integrity verification.
- Explicit wire protocol version selection.
- Expanded packet metadata and payload validation.
- Additional protocol integrity and compatibility regression tests.

#### Testing and Benchmarks

- Strategy comparison benchmarks.
- Property-based tests for change profiling and delta equivalence.
- Additional regression coverage for transactional publishing, codec synchronization, and protocol integrity.
- Expanded CRDT convergence and replica exchange validation.

### Changed

- Reduced unnecessary snapshot allocations and candidate cloning.
- Reused previous-state buffers and cached state hashes.
- Optimized change profiling using block-based comparisons.
- Expanded documentation for serialization codecs, protocol compatibility, and CRDT replication.
- Clarified the separation between authoritative state synchronization and multi-writer CRDT replication.
- Expanded CI coverage for feature configurations, documentation, examples, benchmarks, and packaging.
- Updated the `full` feature to include optional serialization codecs.
- CRDT support remains explicitly opt-in through the `crdt` feature.

### Fixed

- Transactional state and sequence handling following failed encoding and decoding.
- Strict validation of packet metadata, sequence numbers, and payload contents.
- Integer overflow and malformed delta handling.
- Rejection of oversized reconstructed states and decompressed payloads.
- State preservation following failed integrity verification or deserialization.

### Performance

The V30 encoder benchmark demonstrated reduced encoding latency for a 100 KiB state with approximately 1% mutations.

| Metric                       |  Previous | Optimized |
| ---------------------------- | --------: | --------: |
| Encoding latency             | 293.03 µs | 246.67 µs |
| Estimated updates per second |     3,413 |     4,054 |

- Approximately 15.8% lower measured encoding latency.
- Approximately 18.8% higher estimated update throughput.
- Existing sparse and range delta algorithms were preserved to avoid observed workload-specific regressions.
- Reduced allocation and cloning overhead in the synchronization path.

These results are workload-dependent. Estimated update throughput is derived from encoding latency and does not represent measured network throughput.

See [docs/BENCHMARKS.md](docs/BENCHMARKS.md) for benchmark methodology and additional results.

### Compatibility

- Existing high-level and lower-level synchronization APIs remain available.
- Legacy synchronization APIs retain wire V3 as their default.
- Packet readers support wire versions 2 through 5.
- Typed codec synchronization uses wire V5.
- Existing v2/v3 packets remain readable when schema, compression flags, checksums, and payload contents are compatible with the receiving state type.
- CRDT replication uses a separate envelope and does not replace the authoritative synchronization protocol.
- CRDT support remains disabled by default.
- CRC checksums and state hashes provide corruption detection, not cryptographic authentication.

See [docs/COMPATIBILITY.md](docs/COMPATIBILITY.md) for compatibility requirements.

### Validation

Previously completed development validation includes:

- All-feature compilation and regression suites.
- No-default-feature compilation and regression suites.
- V25 and V30 thousand-client fault and recovery simulations in release mode.
- GitHub Actions CI for protocol-hardening commit `ad95134`.

Final release validation must be completed against the release commit before publication.

---

## [0.32.0]

### Added

- `Publisher::encode` for high-level packet creation and serialization.
- `Subscriber::receive` for high-level packet decoding and application.
- `DecodeConfig` and configurable packet decoding size limits.
- High-level synchronization and recovery examples.
- Malformed-input, oversized-packet, decompression-limit, recovery, and external-style API tests.
- Fuzz targets for packet parsing and subscriber receiving.
- Public API benchmarks.
- Compatibility documentation.

### Changed

- README quickstart now uses the high-level synchronization API.
- Expanded rustdoc for primary public synchronization types.
- CI now includes rustdoc warnings, examples, benchmark compilation, and package validation.
- Clarified transport-independent usage and decode safety limits.

### Compatibility

- Existing lower-level packet APIs remain available.
- No intentional public API breaking changes.
- The writer emits wire version 3 by default.
- The reader accepts wire versions 2 through 3.
- Version 0.30.1 v2/v3 packets remain readable when schema, compression flags, checksums, and payload contents are compatible with the subscriber state type.

---

## [0.30.1] - 2026-07-28

### Changed

- Cleaned public benchmark and test filenames.
- Improved deterministic public API recovery testing.
- Added GitHub repository metadata.
- Removed obsolete internal validation scripts.

### Fixed

- Fixed a public API recovery test that could incorrectly expect a delta when the adaptive encoder selected a snapshot.

---

## [0.30.0]

### Added

- Curated public synchronization API:
  - `Publisher<T>`
  - `Subscriber<T>`
  - `Apply<T>`
  - `prelude`
- `Publisher::builder()` for public policy configuration.
- `Packet::to_bytes()` and `Packet::from_bytes()` convenience methods.
- Public API and recovery examples.
- Dedicated public API regression tests.
- V30 fast adaptive encoder with a bounded two-strategy shortlist.
- Workload change profiling and recent-winner self-tuning.
- Compression feedback and minimum-payload gating.
- Partial chunk repair with final hash verification.
- Recovery planner selecting between replay, partial repair, and snapshot recovery.
- Runtime limits, backpressure decisions, and runtime metrics.
- V30 validation tests, Criterion benchmarks, and CLI benchmarks.
- Protocol, security, and test-plan documentation.

### Changed

- Reorganized release, security, architecture, protocol, and benchmark documentation under `docs/`.
- Added CI release gates for formatting, all-feature checks, Clippy with warnings denied, tests, rustdoc, and V30 validation.

### Fixed

- Incorporated V25 fixes discovered during local compilation and validation.

---

## [0.25.0]

### Added

- V25 byte-state adaptive synchronization engine.
- Smart delta strategies:
  - Sparse
  - Contiguous ranges
  - XOR
  - Splice
  - Chunks
- Raw and zstd candidate competition across smart delta strategies.
- Lightweight adaptive compression threshold tuning.
- Bounded reorder buffering for short out-of-order gaps.
- Bounded recovery history and replay-versus-snapshot planning.
- Recovery replay planning integrated into asynchronous publisher sessions.
- Deterministic fault and recovery simulations covering late joins, long disconnects, reordered packets, duplicates, packet loss, and global resynchronization storms.
- Shared-snapshot resynchronization storm benchmark.
- Edge-case tests covering resizing, malformed deltas, stale and future packets, corruption, schema mismatch, and 64 MiB boundaries.
- Property-based tests and Criterion microbenchmarks.
- Smart-delta, workload, recovery, and client-scale benchmark matrices.

### Compatibility

- Preserved V20 protocol v3 envelope compatibility.
- Preserved existing transport adapters.

---

## [0.20.0]

### Added

- Four-way snapshot, delta, and zstd adaptive selection.
- Stable recovery sequence behavior.
- Wire v2/v3 envelope compatibility.
- Stricter protocol validation.
- Schema migration support.
- Multi-client deterministic fault testing.

---

## Release Information

DeltaStream is currently in public preview. Before version `1.0.0`, minor releases may refine public APIs and protocol compatibility rules.

- [GitHub repository](https://github.com/ABDULHAMIT-KAHYA/delta-stream)
- [GitHub releases](https://github.com/ABDULHAMIT-KAHYA/delta-stream/releases)
- [Crates.io](https://crates.io/crates/delta-stream)
- [API documentation](https://docs.rs/delta-stream)
- [Compatibility documentation](docs/COMPATIBILITY.md)
- [Security documentation](docs/SECURITY.md)
