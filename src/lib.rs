//! DeltaStream is a state-aware synchronization library for realtime Rust applications.
//!
//! It sends an initial snapshot and then compact state deltas when doing so is cheaper,
//! while validating sequence/base-state relationships on the receiver. When the chain
//! breaks, the receiver reports that recovery is required instead of applying an unsafe
//! delta.
//!
//! # Quick start
//!
//! ```
//! # #[cfg(feature = "derive")]
//! # fn main() -> Result<(), delta_stream::DeltaError> {
//! use delta_stream::{DeltaState, Publisher, Subscriber};
//! use serde::{Deserialize, Serialize};
//!
//! #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, DeltaState)]
//! struct GameState {
//!     x: i32,
//!     hp: u16,
//! }
//!
//! let mut publisher = Publisher::<GameState>::new();
//! let mut subscriber = Subscriber::<GameState>::new();
//!
//! let bytes = publisher.encode(&GameState { x: 10, hp: 100 })?;
//! subscriber.receive(&bytes)?;
//!
//! assert_eq!(subscriber.state().map(|state| state.hp), Some(100));
//! # Ok(())
//! # }
//! # #[cfg(not(feature = "derive"))]
//! # fn main() {}
//! ```
//!
//! # Synchronization flow
//!
//! ```text
//! Application state
//!     -> Publisher
//!     -> snapshot or delta packet
//!     -> serialized bytes
//!     -> any byte-capable transport
//!     -> received bytes
//!     -> Subscriber
//!     -> validated synchronized state
//! ```
//!
//! # Transport model
//!
//! DeltaStream produces and consumes [`Packet`] values. A transport is responsible for
//! moving the serialized packet bytes between peers. Optional adapters are available for
//! PubNub, WebSocket, MQTT, and NATS behind Cargo features.

//!
//! # Synchronization models
//!
//! DeltaStream provides two distinct synchronization models:
//!
//! - **Authoritative synchronization:** a publisher produces snapshots and
//!   adaptive deltas, while subscribers validate and reconstruct state.
//! - **Multi-writer replication:** optional state-based CRDTs allow independent
//!   replicas to update and merge supported replicated data structures.
//!
//! CRDT replication is separate from the authoritative packet protocol.
//! Arbitrary application structs do not automatically become CRDTs.
//!
//! # Typed codec synchronization
//!
//! [`CodecPublisher`] and [`CodecSubscriber`] provide typed synchronization
//! through the [`StateCodec`] serialization interface.
//!
//! Supported codecs:
//!
//! - JSON through [`JsonCodec`].
//! - CBOR through `CborCodec` with the `codec-cbor` feature.
//! - MessagePack through `MessagePackCodec` with the `codec-msgpack` feature.
//! - Custom serialization through implementations of [`StateCodec`].
//!
//! Typed codec synchronization does not require the `DeltaState` derive macro.
//!
//! ```
//! use delta_stream::{
//!     CodecApplyResult, CodecPublisher, CodecSubscriber, JsonCodec,
//! };
//!
//! let mut publisher =
//!     CodecPublisher::<u64, _>::new("counter/v1", JsonCodec).unwrap();
//!
//! let mut subscriber =
//!     CodecSubscriber::<u64, _>::new("counter/v1", JsonCodec);
//!
//! let bytes = publisher.encode(&42).unwrap();
//!
//! assert_eq!(
//!     subscriber.receive(&bytes).unwrap(),
//!     CodecApplyResult::Applied { sequence: 1 }
//! );
//!
//! assert_eq!(subscriber.state(), Some(&42));
//! assert_eq!(publisher.wire_version(), 5);
//! ```
//!
//! Both peers must use compatible schemas and serialization codecs.
//!
//! # Multi-writer CRDT replication
//!
//! Enable the `crdt` feature to use state-based replicated data structures.
//!
//! Supported structures include:
//!
//! - `GCounter`: grow-only counter.
//! - `PNCounter`: incrementing and decrementing counter.
//! - `LwwRegister`: last-write-wins register.
//! - `OrSet`: observed-remove set.
//! - `OrMap`: observed-remove map.
//!
//! `CrdtReplica` manages replicated state and exchanges CRDT envelopes.
//! Envelope encoding supports optional compression.
//!
//! Replicas can converge after independent updates when their states are
//! eventually exchanged and merged. Replica identity and application-level
//! timestamp policies must be managed correctly by the application.
//!
//! ```
//! # #[cfg(feature = "crdt")]
//! # fn main() -> Result<(), delta_stream::crdt::CrdtError> {
//! use delta_stream::crdt::{
//!     decode_crdt_envelope, encode_crdt_envelope,
//!     CrdtDecodeConfig, CrdtReplica, OrMap, PNCounter, ReplicaId,
//! };
//!
//! type Cart = OrMap<String, PNCounter>;
//!
//! let id_a = ReplicaId::new("replica-a").unwrap();
//! let id_b = ReplicaId::new("replica-b").unwrap();
//!
//! let mut a = CrdtReplica::new(id_a.clone(), Cart::new());
//! let mut b = CrdtReplica::new(id_b.clone(), Cart::new());
//!
//! a.state_mut().insert(
//!     &id_a, "apples".to_string(), PNCounter::new()
//! )?;
//!
//! a.state_mut()
//!     .get_mut(&"apples".to_string())
//!     .unwrap()
//!     .increment(&id_a, 2)?;
//!
//! b.state_mut().insert(
//!     &id_b, "bananas".to_string(), PNCounter::new()
//! )?;
//!
//! b.state_mut()
//!     .get_mut(&"bananas".to_string())
//!     .unwrap()
//!     .increment(&id_b, 4)?;
//!
//! let a_bytes = encode_crdt_envelope(&a.make_envelope()?)?;
//! let b_bytes = encode_crdt_envelope(&b.make_envelope()?)?;
//!
//! let a_envelope =
//!     decode_crdt_envelope(&a_bytes, CrdtDecodeConfig::default())?;
//! let b_envelope =
//!     decode_crdt_envelope(&b_bytes, CrdtDecodeConfig::default())?;
//!
//! a.merge_envelope(&b_envelope)?;
//! b.merge_envelope(&a_envelope)?;
//!
//! assert_eq!(a.state(), b.state());
//! # Ok(())
//! # }
//! # #[cfg(not(feature = "crdt"))]
//! # fn main() {}
//! ```
//!
//! CRDT envelopes use a separate encoding format from authoritative packets.
//!
//! # Adaptive encoding
//!
//! The synchronization engine can select between snapshot and delta
//! representations based on the encoded cost and configured policies.
//!
//! Advanced integrations can access byte-state encoders, change profiling,
//! strategy selection and adaptive compression policies through [`advanced`].
//!
//! Delta encoding is not guaranteed to be smaller than a snapshot for every
//! workload. Encoding decisions depend on state size, mutation patterns,
//! compression effectiveness and configuration.
//!
//! # Recovery and ordering
//!
//! Subscribers validate packet sequences and base-state relationships.
//! Missing or incompatible state can require recovery rather than applying
//! an unsafe delta.
//!
//! Recovery building blocks include:
//!
//! - Snapshot-based recovery.
//! - Bounded recovery history and replay planning.
//! - Reorder buffering.
//! - Partial chunk repair.
//!
//! See [`Apply`], [`CodecApplyResult`], [`recovery_history`],
//! [`reorder`] and [`PartialRepair`].
//!
//! Transport delivery guarantees remain the responsibility of the application
//! and its selected transport.
//!
//! # Wire protocol compatibility
//!
//! Authoritative packet readers support wire versions 2 through 5.
//!
//! | Wire version | Integrity capabilities |
//! | --- | --- |
//! | V2 | Payload checksum |
//! | V3 | Payload checksum |
//! | V4 | Header and payload integrity |
//! | V5 | Reconstructed-state integrity verification in addition to packet integrity |
//!
//! Legacy synchronization APIs retain wire V3 as their default.
//! Typed codec synchronization uses wire V5.
//!
//! See [`Packet`], [`MIN_WIRE_VERSION`], [`WIRE_VERSION`] and
//! [`DEFAULT_WIRE_VERSION`].
//!
//! Wire compatibility also depends on compatible schemas, codecs,
//! compression flags and packet contents.
//!
//! # Integrity and resource limits
//!
//! DeltaStream provides validation mechanisms for malformed packets,
//! sequence relationships, schema compatibility and integrity checks.
//!
//! [`DecodeConfig`] exposes configurable packet decoding limits.
//! [`MAX_WIRE_PAYLOAD`] and [`MAX_LOGICAL_PAYLOAD`] describe protocol
//! payload bounds.
//!
//! Failed validation must not be treated as a successful state update.
//! CRC checksums and state hashes provide corruption detection, not
//! cryptographic authentication.
//!
//! Applications handling untrusted peers should also enforce authentication,
//! authorization, transport security and appropriate resource limits.
//!
//! # Runtime controls
//!
//! [`RuntimeLimits`], [`RuntimeMetrics`] and [`backpressure_decision`]
//! provide building blocks for controlling synchronization workloads
//! and handling backpressure.
//!
//! These mechanisms complement application-level scheduling, queue
//! management and transport-specific delivery policies.
//!
//! # Cargo features
//!
//! | Feature | Purpose |
//! | --- | --- |
//! | `derive` | Enables the `DeltaState` derive macro |
//! | `zstd-compression` | Enables zstd compression selection |
//! | `crdt` | Enables multi-writer CRDT replication |
//! | `codec-cbor` | Enables CBOR serialization |
//! | `codec-msgpack` | Enables MessagePack serialization |
//! | `all-codecs` | Enables both optional codecs |
//! | `async-runtime` | Enables asynchronous sessions and transport interfaces |
//! | `pubnub-transport` | Enables the PubNub adapter |
//! | `websocket-transport` | Enables the WebSocket adapter |
//! | `mqtt-transport` | Enables the MQTT adapter |
//! | `nats-transport` | Enables the NATS adapter |
//! | `all-transports` | Enables all bundled transport adapters |
//! | `full` | Enables derive, compression, all codecs and all transports |
//!
//! Default features are `derive` and `zstd-compression`.
//! JSON serialization is available without optional codec features.
//!
//! The `full` feature does not include `crdt`.
//! Enable both explicitly to use all supported capabilities:
//!
//! ```toml
//! delta-stream = { version = "0.33.1", features = ["full", "crdt"] }
//! ```
//!
//! # Advanced integrations
//!
//! Most applications should start with [`Publisher`], [`Subscriber`],
//! [`CodecPublisher`] or [`CodecSubscriber`].
//!
//! The [`advanced`] module exposes lower-level synchronization engines,
//! migration support, recovery planners and tuning policies.
//!
//! # Further documentation
//!
//! - [Project repository](https://github.com/ABDULHAMIT-KAHYA/delta-stream)
//! - [Architecture](https://github.com/ABDULHAMIT-KAHYA/delta-stream/blob/main/docs/ARCHITECTURE.md)
//! - [Wire protocol](https://github.com/ABDULHAMIT-KAHYA/delta-stream/blob/main/docs/PROTOCOL.md)
//! - [Serialization codecs](https://github.com/ABDULHAMIT-KAHYA/delta-stream/blob/main/docs/CODECS.md)
//! - [CRDT replication](https://github.com/ABDULHAMIT-KAHYA/delta-stream/blob/main/docs/CRDT.md)
//! - [Compatibility](https://github.com/ABDULHAMIT-KAHYA/delta-stream/blob/main/docs/COMPATIBILITY.md)
//! - [Security](https://github.com/ABDULHAMIT-KAHYA/delta-stream/blob/main/docs/SECURITY.md)
//! - [Benchmarks](https://github.com/ABDULHAMIT-KAHYA/delta-stream/blob/main/docs/BENCHMARKS.md)

extern crate self as delta_stream;

pub mod api;
pub mod codec;
pub mod codec_sync;
#[cfg(feature = "crdt")]
pub mod crdt;
pub mod error;
pub mod packet;
pub mod partial_repair;
pub mod recovery_history;
pub mod reorder;
pub mod runtime;
pub mod schema;
#[cfg(feature = "async-runtime")]
pub mod session;
#[cfg(feature = "async-runtime")]
pub mod transport;

// Compatibility and advanced building blocks remain public in v0.30.0 so existing users
// are not broken, but they are hidden from the primary rustdoc surface.
#[doc(hidden)]
pub mod adaptive;
#[doc(hidden)]
pub mod app;
#[doc(hidden)]
pub mod binary;
#[doc(hidden)]
pub mod byte_sync;
#[doc(hidden)]
pub mod chaos;
#[doc(hidden)]
pub mod compat;
#[doc(hidden)]
pub mod control;
#[doc(hidden)]
pub mod demo_server;
#[doc(hidden)]
pub mod edge_cases;
#[doc(hidden)]
pub mod fast_selector;
#[doc(hidden)]
pub mod metrics;
#[doc(hidden)]
pub mod migration;
#[doc(hidden)]
pub mod multi_client;
#[doc(hidden)]
pub mod recovery_v30;
#[doc(hidden)]
pub mod replay;
#[doc(hidden)]
pub mod smart_delta;
#[doc(hidden)]
pub mod state;
#[doc(hidden)]
pub mod sync;
#[doc(hidden)]
pub mod torture;
#[doc(hidden)]
pub mod v25_bench;
#[doc(hidden)]
pub mod v25_validation;
#[doc(hidden)]
pub mod v30_bench;
#[doc(hidden)]
pub mod v30_sync;
#[doc(hidden)]
pub mod v30_torture;
#[doc(hidden)]
pub mod v30_validation;
#[doc(hidden)]
pub mod validation;
#[cfg(feature = "websocket-transport")]
#[doc(hidden)]
pub mod ws_broker;

pub use api::{Publisher, PublisherBuilder, StatePublisher, StateSubscriber, Subscriber};

#[cfg(feature = "codec-cbor")]
pub use codec::CborCodec;

#[cfg(feature = "codec-msgpack")]
pub use codec::MessagePackCodec;

pub use codec::{JsonCodec, StateCodec};

pub use codec_sync::{CodecApplyResult, CodecPublisher, CodecPublisherBuilder, CodecSubscriber};

pub use error::DeltaError;
pub use packet::{
    DecodeConfig, Packet, PacketKind, DEFAULT_WIRE_VERSION, MAX_LOGICAL_PAYLOAD, MAX_WIRE_PAYLOAD,
    MIN_WIRE_VERSION, WIRE_VERSION,
};
pub use partial_repair::{ChunkManifest, ChunkPatch, PartialRepair};
pub use runtime::{backpressure_decision, BackpressureDecision, RuntimeLimits, RuntimeMetrics};
pub use schema::DeltaState;
pub use sync::GenericApplyResult as Apply;

#[cfg(feature = "derive")]
pub use delta_stream_derive::DeltaState;

/// Common imports for application code.
pub mod prelude {
    pub use crate::{Apply, DeltaError, DeltaState, Packet, PacketKind, Publisher, Subscriber};
}

/// Lower-level protocol and tuning types for advanced integrations.
pub mod advanced {
    pub use crate::adaptive::{AdaptivePolicy, EncodeDecision, EncodeMode};
    pub use crate::byte_sync::{
        ByteApplyResult, ByteEncodeDecision, ByteEncodeMode, ByteStateDecoder, ByteStateEncoder,
        V25Policy,
    };
    pub use crate::compat::Capabilities;
    pub use crate::fast_selector::{ChangeProfile, SelectorPolicy, StrategyAdvisor};
    pub use crate::migration::MigrationRegistry;
    pub use crate::recovery_history::{RecoveryHistory, RecoveryPlan};
    pub use crate::recovery_v30::{plan_recovery, V30RecoveryPlan};
    pub use crate::reorder::{ReorderApplyResult, ReorderDecoder};
    pub use crate::smart_delta::{AdaptiveTuner, SmartDeltaKind, SmartDeltaPolicy};
    pub use crate::state::AgentState;
    pub use crate::sync::{
        ApplyResult, Decoder, Encoder, GenericApplyResult, GenericDecoder, GenericEncoder,
    };
    pub use crate::v30_sync::{FastByteStateEncoder, V30Decision, V30EncodeMode, V30Policy};
}

// Backward-compatible root re-exports retained for v0.30.0.
#[doc(hidden)]
pub use adaptive::{AdaptivePolicy, EncodeDecision, EncodeMode};
#[doc(hidden)]
pub use byte_sync::{
    ByteApplyResult, ByteEncodeDecision, ByteEncodeMode, ByteStateDecoder, ByteStateEncoder,
    V25Policy,
};
#[doc(hidden)]
pub use compat::Capabilities;
#[doc(hidden)]
pub use fast_selector::{ChangeProfile, SelectorPolicy, StrategyAdvisor};
#[doc(hidden)]
pub use migration::MigrationRegistry;
#[doc(hidden)]
pub use multi_client::MultiClientReport;
#[doc(hidden)]
pub use recovery_history::{RecoveryHistory, RecoveryPlan};
#[doc(hidden)]
pub use recovery_v30::{plan_recovery, V30RecoveryPlan};
#[doc(hidden)]
pub use smart_delta::{AdaptiveTuner, SmartDeltaKind, SmartDeltaPolicy};
#[doc(hidden)]
pub use state::AgentState;
#[doc(hidden)]
pub use sync::{ApplyResult, Decoder, Encoder, GenericApplyResult, GenericDecoder, GenericEncoder};
#[doc(hidden)]
pub use torture::TortureReport;
#[doc(hidden)]
pub use v30_sync::{FastByteStateEncoder, V30Decision, V30EncodeMode, V30Policy};
#[doc(hidden)]
pub use v30_torture::V30TortureReport;

/// Runs the bundled CLI/demo application.
#[doc(hidden)]
pub use app::run;
