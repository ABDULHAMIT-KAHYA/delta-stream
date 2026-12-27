# DeltaStream

<p align="center">
  <strong>Reliable application-state synchronization for Rust.</strong>
</p>

<p align="center">
  <a href="https://crates.io/crates/delta-stream">
    <img src="https://img.shields.io/crates/v/delta-stream.svg" alt="crates.io version">
  </a>
  <a href="https://docs.rs/delta-stream">
    <img src="https://docs.rs/delta-stream/badge.svg" alt="docs.rs">
  </a>
  <a href="https://github.com/ABDULHAMIT-KAHYA/delta-stream/actions/workflows/ci.yml">
    <img src="https://github.com/ABDULHAMIT-KAHYA/delta-stream/actions/workflows/ci.yml/badge.svg" alt="CI">
  </a>
  <a href="LICENSE">
    <img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="MIT License">
  </a>
</p>

DeltaStream turns serializable Rust state into validated **snapshot** or **delta** packets that can travel over any byte-capable transport.

```text
State -> Publisher -> bytes -> transport -> bytes -> Subscriber -> synchronized state
```

It works above TCP, WebSocket, PubNub, MQTT, NATS, IPC, files, or any custom transport.

DeltaStream also provides an optional state-based CRDT layer for multi-writer replication and conflict resolution.

> **Release:** `0.33.0`
> **Status:** Public preview

## Why DeltaStream?

Sending a complete state object after every small update wastes bandwidth and makes recovery logic your problem.

DeltaStream provides:

- Snapshot and delta generation.
- Automatic snapshot-versus-delta selection.
- Optional zstd compression.
- Sequence and duplicate detection.
- State-hash validation.
- CRC32 packet integrity checks.
- Explicit recovery after packet loss.
- Bounded decoding for untrusted input.
- Transport-independent serialized bytes.
- Optional CBOR and MessagePack codecs.
- Optional multi-writer CRDT replication.

DeltaStream operates at the application-state synchronization layer. It complements existing transports rather than replacing them.

## Installation

```toml
[dependencies]
delta-stream = "0.33.0"
serde = { version = "1", features = ["derive"] }
```

For optional transport and codec support:

```toml
[dependencies]
delta-stream = { version = "0.33.0", features = ["full"] }
```

For multi-writer CRDT replication:

```toml
[dependencies]
delta-stream = { version = "0.33.0", features = ["crdt"] }
```

## Quick Start

```rust
use delta_stream::{DeltaState, Publisher, Subscriber};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeltaState)]
struct PlayerState {
    name: String,
    x: i32,
    y: i32,
    health: u16,
}

fn main() -> Result<(), delta_stream::DeltaError> {
    let mut publisher = Publisher::<PlayerState>::new();
    let mut subscriber = Subscriber::<PlayerState>::new();

    let state = PlayerState {
        name: "Abdulhamit".into(),
        x: 10,
        y: 20,
        health: 100,
    };

    let bytes = publisher.encode(&state)?;
    subscriber.receive(&bytes)?;

    assert_eq!(subscriber.state(), Some(&state));

    println!("State synchronized.");
    Ok(())
}
```

The common path is intentionally small:

```rust
let bytes = publisher.encode(&state)?;
subscriber.receive(&bytes)?;
```

## Updates

The first call normally creates a snapshot. Later compatible changes may be encoded as smaller deltas.

```rust
let first = PlayerState {
    name: "Abdulhamit".into(),
    x: 10,
    y: 20,
    health: 100,
};

subscriber.receive(&publisher.encode(&first)?)?;

let updated = PlayerState {
    x: 11,
    health: 98,
    ..first
};

subscriber.receive(&publisher.encode(&updated)?)?;

assert_eq!(subscriber.state(), Some(&updated));
```

DeltaStream selects between snapshot and delta representations rather than assuming that a delta is always smaller.

## Packet-Loss Recovery

When a required delta is missing, the subscriber returns `Apply::NeedSnapshot`.

```rust
use delta_stream::Apply;

match subscriber.receive(&bytes)? {
    Apply::Applied { sequence, .. } => {
        println!("Applied sequence {sequence}");
    }

    Apply::Duplicate { sequence } => {
        println!("Ignored duplicate sequence {sequence}");
    }

    Apply::NeedSnapshot {
        local_sequence,
        required_sequence,
    } => {
        println!(
            "Recovery required: local={local_sequence:?}, required={required_sequence}"
        );
    }
}
```

Create a recovery snapshot with:

```rust
let packet = publisher.recovery_snapshot(&current_state)?;
subscriber.apply(packet)?;
```

Recovery snapshots preserve the publisher's current sequence, so repairing one subscriber does not disrupt healthy subscribers.

DeltaStream detects synchronization gaps and provides recovery mechanisms. The application or transport remains responsible for delivering recovery requests and responses.

## Lower-Level Packet API

Use the packet API when you need metadata inspection, persistence, custom buffering, or transport-specific control.

```rust
use delta_stream::Packet;

let packet = publisher.update(&state)?;
let bytes = packet.to_bytes()?;

let packet = Packet::from_bytes(&bytes)?;
let result = subscriber.apply(packet)?;
```

The high-level methods are equivalent to:

```text
Publisher::encode   = Publisher::update + Packet::to_bytes
Subscriber::receive = Packet::from_bytes + Subscriber::apply
```

## Serialization and Codecs

DeltaStream uses a binary packet envelope for transmitting application-state snapshots and deltas.

Optional codec features provide additional serialization formats:

| Codec       | Feature         |
| ----------- | --------------- |
| JSON        | Core support    |
| CBOR        | `codec-cbor`    |
| MessagePack | `codec-msgpack` |

Enable CBOR support:

```toml
delta-stream = { version = "0.33.0", features = ["codec-cbor"] }
```

Enable MessagePack support:

```toml
delta-stream = { version = "0.33.0", features = ["codec-msgpack"] }
```

Enable both optional codecs:

```toml
delta-stream = { version = "0.33.0", features = ["all-codecs"] }
```

Serialization codecs and the DeltaStream packet envelope serve different purposes. Codec selection determines how supported data is serialized, while the packet envelope carries synchronization and integrity metadata.

Typed synchronization is available through `CodecPublisher` and `CodecSubscriber`, with custom serialization supported through `StateCodec<T>`.

See [Codecs](docs/CODECS.md) for usage and configuration.

## Decode Safety

`Packet::from_bytes` and `Subscriber::receive` use bounded defaults:

- Maximum encoded packet size: `64 MiB + header`.
- Maximum decompressed payload: `64 MiB`.

Use `DecodeConfig` for tighter deployment limits:

```rust
use delta_stream::{DecodeConfig, Subscriber};

let config = DecodeConfig {
    max_packet_bytes: 1024 * 1024,
    max_decompressed_bytes: 8 * 1024 * 1024,
};

let subscriber = Subscriber::<PlayerState>::with_decode_config(config);
```

Malformed, truncated, corrupted, unsupported, or oversized packets return controlled errors instead of panicking.

A rejected packet does not partially mutate subscriber state.

CRC32 checksums provide corruption detection, not cryptographic authentication or protection against intentional packet modification.

See [docs/SECURITY.md](docs/SECURITY.md).

## Compatibility

DeltaStream 0.33.0 supports wire versions 2 through 5.

| Wire version | Integrity coverage |
| --- | --- |
| V2 | Payload checksum |
| V3 (legacy default) | Payload checksum |
| V4 | Header and payload integrity |
| V5 | Header, payload and reconstructed-state integrity |

Legacy synchronization APIs retain wire V3 by default.
Typed codec synchronization uses wire V5.

Explicit version selection is available through:

- `Packet::encode_with_version()`
- `PublisherSession::with_wire_version()`

Schema compatibility is based on the `DeltaState` schema hash.

Incompatible deltas are rejected, while snapshot migrations remain explicit through `MigrationRegistry`.

CRC32 and state hashes provide corruption detection, not cryptographic authentication.

See [Compatibility](docs/COMPATIBILITY.md) for details.

## Optional CRDT Support

The `crdt` feature adds a separate multi-writer replicated-value layer.

It does not change the authoritative `Publisher`/`Subscriber` synchronization API, and both models can be used in the same application.

### Authoritative mode

```text
Application
    |
Publisher / Subscriber
    |
DeltaStream snapshot, delta and recovery
    |
PubNub / WebSocket / TCP / QUIC
```

### CRDT mode

```text
Application
    |
CRDT merge logic
    |
DeltaStream envelope / encoding / compression
    |
PubNub / WebSocket / TCP / QUIC
```

Enable CRDT support:

```toml
[dependencies]
delta-stream = { version = "0.33.0", features = ["crdt"] }
```

### Supported CRDT types

| Type          | Purpose                                 |
| ------------- | --------------------------------------- |
| `GCounter`    | Grow-only distributed counter           |
| `PNCounter`   | Distributed increment/decrement counter |
| `LwwRegister` | Last-write-wins register                |
| `OrSet`       | Observed-remove set                     |
| `OrMap`       | Observed-remove map                     |

`CrdtReplica` and CRDT envelopes make the full-state exchange workflow explicit:

```text
Mutate local state
        |
Create CRDT envelope
        |
Encode bytes
        |
Deliver through transport
        |
Decode envelope
        |
Merge replicated state
```

Duplicate and reordered CRDT messages are safe, but eventual delivery is still required for convergence.

PubNub and other transports deliver bytes; they are not the merge authority and do not provide central conflict resolution.

CRDT envelope compression is optional and separate from authoritative packet sequencing.

`LwwRegister` timestamps are supplied by the application. Use monotonic logical timestamps, Lamport clocks, or another suitable ordering source.

This feature does not claim:

- Arbitrary Rust struct CRDT support.
- Collaborative-text semantics.
- Authentication or encryption.
- Automatic persistence.
- Guaranteed convergence without eventual delivery.

See [docs/CRDT.md](docs/CRDT.md).

## Transport Support

DeltaStream can operate over any transport capable of carrying serialized bytes.

Optional adapters are available for:

| Transport | Feature               |
| --------- | --------------------- |
| PubNub    | `pubnub-transport`    |
| WebSocket | `websocket-transport` |
| MQTT      | `mqtt-transport`      |
| NATS      | `nats-transport`      |

Custom transports can use the packet encoding and decoding APIs directly.

The core synchronization layer does not require a specific messaging provider or network protocol.

## Feature Flags

| Feature               | Purpose                                                                                   |
| --------------------- | ----------------------------------------------------------------------------------------- |
| `derive`              | Re-export `#[derive(DeltaState)]`. Enabled by default.                                    |
| `zstd-compression`    | Enable adaptive zstd candidates. Enabled by default.                                      |
| `crdt`                | Enable optional state-based CRDT types. Disabled by default.                              |
| `async-runtime`       | Enable asynchronous runtime support.                                                      |
| `codec-cbor`          | Enable CBOR serialization support.                                                        |
| `codec-msgpack`       | Enable MessagePack serialization support.                                                 |
| `all-codecs`          | Enable both optional codecs.                                                              |
| `pubnub-transport`    | Enable the PubNub adapter.                                                                |
| `websocket-transport` | Enable the WebSocket adapter.                                                             |
| `mqtt-transport`      | Enable the MQTT adapter.                                                                  |
| `nats-transport`      | Enable the NATS adapter.                                                                  |
| `all-transports`      | Enable every included transport adapter.                                                  |
| `full`                | Enable derive, compression, all transports, and all optional codecs. CRDT remains opt-in. |

Transport features remain optional, so the core crate does not require an async runtime unless a selected adapter needs one.

To enable every available capability, including CRDT:

```toml
delta-stream = { version = "0.33.0", features = ["full", "crdt"] }
```

## Examples

Clone the repository:

```bash
git clone https://github.com/ABDULHAMIT-KAHYA/delta-stream.git
cd delta-stream
```

### Authoritative synchronization

```bash
cargo run --example quickstart
cargo run --example basic_sync
cargo run --example recovery
cargo run --example smart_bytes
```

- `quickstart` introduces the synchronization API.
- `basic_sync` demonstrates snapshot and delta synchronization.
- `recovery` drops a packet, detects the gap, applies a recovery snapshot, and verifies convergence.
- `smart_bytes` demonstrates the smart byte-oriented synchronization API.

### CRDT replication

```bash
cargo run --example crdt_counter --features crdt
cargo run --example crdt_register --features crdt
cargo run --example crdt_orset --features crdt
cargo run --example crdt_ormap --features crdt
cargo run --example crdt_replica_exchange --features crdt
```

### CRDT over PubNub

```bash
cargo run --example crdt_pubnub --features "crdt pubnub-transport"
```

The PubNub example demonstrates PubNub as a CRDT byte-delivery layer rather than a central merge authority.

## Benchmarks

DeltaStream includes benchmarks for evaluating serialization, synchronization strategies, encoding performance, public API performance, and CRDT operations.

Run the benchmark suite:

```bash
cargo bench --workspace --all-features
```

Run individual benchmarks:

```bash
cargo bench --bench codec
cargo bench --bench fast_encoder
cargo bench --bench public_api
cargo bench --bench serialization
cargo bench --bench strategy_comparison
cargo bench --bench crdt --features crdt
```

Benchmark results depend on state structure, change frequency, payload entropy, serialization format, compression settings, and hardware.

DeltaStream does not guarantee that every delta is smaller or faster than a full snapshot.

See [docs/BENCHMARKS.md](docs/BENCHMARKS.md) for benchmark methodology and measured results.

## Validation

Run formatting, compilation, linting, tests, and benchmark compilation:

```bash
cargo fmt --all -- --check
cargo check --workspace --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
cargo bench --workspace --all-features --no-run
```

Validate the core crate without default features:

```bash
cargo check -p delta-stream --no-default-features
cargo test -p delta-stream --no-default-features
```

Run heavy ignored tests explicitly:

```bash
cargo test --workspace --all-features -- --ignored --nocapture
```

The repository includes tests covering synchronization, recovery, compatibility, bounded decoding, packet integrity, codecs, CRDT operations, and property-based behavior.

## Fuzzing

The repository includes fuzz targets for packet decoding and subscriber receiving.

```bash
rustup toolchain install nightly
cargo install cargo-fuzz

cargo +nightly fuzz run packet_from_bytes
cargo +nightly fuzz run subscriber_receive
```

Native Windows fuzzing may require the Visual Studio C++ AddressSanitizer runtime.

Both targets completed extended pre-release runs for `0.32.0` without crash artifacts or sanitizer failures.

Fuzzing does not replace a formal security audit.

## Use Cases

DeltaStream is intended for applications that repeatedly synchronize changing state, including:

- Real-time dashboards.
- Multiplayer application state.
- Financial data and analytics systems.
- IoT device state.
- Distributed application services.
- Bandwidth-sensitive synchronization.
- Collaborative application state using supported CRDT types.
- Custom messaging and event-driven infrastructure.

Applications should evaluate DeltaStream against their actual workload before production deployment.

## Limitations

DeltaStream does not provide:

- Network delivery guarantees.
- Authentication or authorization.
- Encryption.
- Global persistence.
- Cross-language protocol stability.
- Automatic arbitrary schema migration.
- Media compression.

High-entropy or completely unrelated state changes may be more efficient as snapshots.

CRDT convergence requires eventual delivery and compatible merge semantics.

Before `1.0`, minor releases may refine APIs and compatibility rules.

## Documentation

- [Architecture](docs/ARCHITECTURE.md)
- [Protocol and recovery](docs/PROTOCOL.md)
- [Compatibility](docs/COMPATIBILITY.md)
- [Optional CRDT support](docs/CRDT.md)
- [Benchmarks](docs/BENCHMARKS.md)
- [Security](docs/SECURITY.md)
- [Release process](docs/RELEASE.md)
- [Changelog](CHANGELOG.md)
- [API reference](https://docs.rs/delta-stream)
- [Crates.io](https://crates.io/crates/delta-stream)

## Contributing

Contributions, bug reports, benchmark results, and reproducible synchronization issues are welcome.

When reporting an issue, include:

- DeltaStream version.
- Rust toolchain and operating system.
- Enabled Cargo features.
- Minimal reproducible example.
- Expected and actual behavior.

Please run formatting, linting, and relevant tests before submitting a pull request.

## License

Licensed under the [MIT License](LICENSE).
