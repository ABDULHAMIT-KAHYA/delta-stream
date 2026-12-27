# Changelog

## [0.32.0] - Unreleased

### Added

- Optional CRDT `Dot`, `OrSet`, `OrMap`, `CrdtEnvelope`, `CrdtReplica`, and future-facing `DeltaCrdt` APIs behind the `crdt` feature.
- CRDT envelope encoding with optional zstd compression outside the authoritative Publisher/Subscriber packet protocol.
- OR-Set, OR-Map, local replica exchange, and PubNub CRDT examples.
- Deterministic, property, fault-simulation, and benchmark coverage for the new CRDT APIs.

- High-level `Publisher::encode` and `Subscriber::receive` APIs.
- Configurable packet decoding and resource limits.
- Wire V4 header and payload integrity validation.
- Wire V5 reconstructed-state integrity verification.
- Pluggable `StateCodec<T>` serialization interface.
- JSON, optional CBOR, and optional MessagePack codecs.
- Typed `CodecPublisher` and `CodecSubscriber` APIs.
- Synchronization, recovery, and compatibility documentation.
- Packet parsing and subscriber fuzz targets.
- Serialization, strategy comparison, and public API benchmarks.
- Property-based tests for change profiling and delta equivalence.

### Changed

- README quickstart now uses the high-level API.
- Expanded rustdoc for primary public synchronization types.
- Clarified transport-independent usage and decode safety limits.
- Reduced unnecessary snapshot allocations and candidate cloning.
- Reused previous-state buffers and cached state hashes.
- Optimized change profiling with block-based comparisons.
- Expanded CI coverage for feature configurations, documentation, examples, benchmarks, and packaging.

### Fixed

- Transactional state and sequence handling on failed encoding and decoding.
- Strict packet metadata, sequence, and payload validation.
- Integer overflow and malformed delta handling.
- Oversized reconstruction and decompression rejection.
- State preservation following failed integrity verification or deserialization.

### Performance

- V30 encoder benchmark latency decreased from 293.03 us to 246.67 us for a 100 KiB state with approximately 1% mutations.
- Approximately 15.8% lower measured latency and 18.8% higher estimated update throughput in this benchmark.
- Preserved existing sparse and range delta algorithms to avoid observed workload-specific regressions.
- Performance results are workload-dependent and do not represent network throughput.

### Compatibility

- Existing lower-level packet APIs remain available.
- Legacy APIs retain wire V3 as the default.
- Packet readers support wire versions 2 through 5.
- Typed codec synchronization uses wire V5.
- Existing v2/v3 packets remain readable when schema, compression flags, checksum, and payload contents are compatible.
- CRC and state hashes provide corruption detection, not cryptographic authentication.

### Validation

- All-feature and no-default-feature compilation and regression suites passed.
- V25 and V30 thousand-client fault and recovery simulations passed in release mode.
- GitHub Actions CI passed for protocol-hardening commit `ad95134`.

## [0.30.1] - 2026-07-28

### Changed

- Cleaned public benchmark and test filenames.
- Improved deterministic public API recovery testing.
- Added GitHub repository metadata.
- Removed obsolete internal validation scripts.

### Fixed

- Fixed a public API recovery test that could incorrectly expect a delta when the adaptive encoder selected a snapshot.
## 0.30.0

- Added a curated public API: `Publisher<T>`, `Subscriber<T>`, `Apply<T>`, and `prelude`.
- Added `Publisher::builder()` for public policy configuration.
- Added `Packet::to_bytes()` / `Packet::from_bytes()` convenience methods.
- Added public API and recovery examples plus dedicated public API regression tests.
- Reorganized release, security, architecture, protocol, and benchmark documentation under `docs/`.
- Added CI release gates for formatting, all-feature checks, Clippy with warnings denied, tests, rustdoc, and V30 validation.
- Added V30 fast adaptive encoder with bounded two-strategy shortlist.
- Added workload change profiling and recent-winner self tuning.
- Added compression feedback and minimum-payload gating.
- Added partial chunk repair with final hash verification.
- Added recovery planner choosing replay, partial repair, or snapshot.
- Added runtime limits, backpressure decisions, and runtime metrics.
- Added V30 validation, tests, Criterion benchmark, CLI benchmark, protocol/security/test-plan docs.
- Incorporated the V25 fixes discovered during local compilation and validation.

## 0.25.0

- Added V25 byte-state adaptive synchronization engine.
- Added smart delta strategies: sparse, contiguous ranges, XOR, splice, and chunks.
- Added raw/zstd candidate competition across smart delta strategies.
- Added lightweight adaptive compression threshold tuning.
- Added bounded reorder buffering for short out-of-order gaps.
- Added bounded recovery history and replay-vs-snapshot planning.
- Integrated recovery replay planning into async publisher sessions.
- Added deterministic hard torture simulation with late joins, long disconnects, reorder, duplicates, drops, and a global resync storm.
- Added shared-snapshot resync-storm benchmark.
- Added V25 edge-case suite including resize, malformed delta, stale/future packets, corruption, schema mismatch, and 64 MiB boundaries.
- Added V25 property tests and Criterion microbenchmarks.
- Added smart-delta, workload, recovery, and client-scale benchmark matrices.
- Preserved V20 protocol v3 envelope compatibility and existing transport adapters.

## 0.20.0

- Added four-way snapshot/delta/zstd adaptive selection.
- Added stable recovery sequence behavior.
- Added v2/v3 envelope compatibility and stricter protocol validation.
- Added schema migration support and multi-client deterministic fault testing.

