# DeltaStream architecture (0.33.0)

The current library retains the V25 and V30 byte-state engines and adds
versioned integrity, typed codecs, and optional independent CRDT replication.

## Layers

1. **State model** — typed `DeltaState` models or byte-state synchronization.
2. **Delta strategy layer** — sparse, ranges, XOR, splice, and chunks.
3. **Adaptive encoding layer** — raw snapshot/delta plus optional zstd candidates and a small self-tuning compression threshold.
4. **Wire protocol** — V2–V5 envelopes with sequence/base sequence, schema hash, CRC32, flags, and bounded payload sizes. Legacy writers default to V3; typed codec streams use V5.
5. **Receiver safety** — base-sequence/base-hash validation, duplicate/stale suppression, bounded reorder buffering.
6. **Recovery** — replay missing contiguous history when cheaper than a snapshot; otherwise use an authoritative current snapshot.
7. **Transport** — PubNub, WebSocket, MQTT, NATS, or local adapters.
8. **Pluggable serialization** — `StateCodec<T>` maps typed state to bytes; `CodecPublisher` and `CodecSubscriber` synchronize these bytes using V5.

## Smart delta formats

All V25 smart-delta payloads begin with a one-byte strategy tag and a varint logical new length. Strategy-specific data follows.

### Sparse

Stores changed indexes as delta-varints plus one replacement byte.

Best fit: scattered small edits.

### Ranges

Stores changed contiguous regions as `(gap, length, bytes)` tuples.

Best fit: runs of adjacent changed bytes.

### XOR

Stores the bytewise XOR of equal-length states.

Best fit: XOR output with strong compressibility. Raw XOR is rarely the winner on its own; zstd(XOR) can be.

### Splice

Stores common prefix length, common suffix length, and replacement middle bytes.

Best fit: insertions, deletions, string/blob edits, growth and shrinkage.

### Chunks

Divides state into fixed-size chunks and stores only changed chunks.

Best fit: larger states with localized block changes.

## V25 exhaustive cost selection

For byte-state synchronization V25 evaluates a family of candidates:

```text
snapshot
zstd(snapshot)
sparse
zstd(sparse)
ranges
zstd(ranges)
xor
zstd(xor)
splice
zstd(splice)
chunks
zstd(chunks)
```

The smallest safe score wins. A configurable compression CPU penalty can bias the selection away from zstd when byte savings are too small to justify additional CPU/latency.

`AdaptiveTuner` raises or lowers the minimum zstd payload threshold based on whether recent compression attempts actually win.

## Recovery history

`RecoveryHistory` retains a bounded number of recently published packets under both packet-count and byte limits.

For a subscriber at sequence `L` and publisher snapshot sequence `P`:

1. Find packets `L+1..P`.
2. Require a contiguous valid delta chain.
3. Sum encoded replay bytes.
4. Replay only if the chain is complete and replay bytes are lower than snapshot bytes.
5. Otherwise send the snapshot.

This bounds memory while reducing unnecessary full-state recovery for small gaps.

## Reorder buffer

`ReorderDecoder` holds a bounded future packet only when the gap is within the configured sequence window and the pending map is below its maximum size. A large gap becomes `NeedRecovery` immediately.

## Resync storm behavior

The V25 hard simulation creates one authoritative recovery snapshot for a global outage and clones/reuses that snapshot across affected clients. This models snapshot coalescing and avoids repeated state serialization/compression for identical recovery state.

## Default resource limits

The wire envelope continues to enforce:

- maximum encoded packet: 64 MiB plus the applicable header
- maximum decompressed logical packet payload: 64 MiB
- unknown flag rejection
- CRC32 verification before application
- explicit schema checks
- configured reconstruction limits and V5 target-state verification

`DecodeConfig` permits tighter limits. See [Security](SECURITY.md) for scope.

## Compatibility

The V25 library keeps the v3 wire envelope and continues accepting the compatible v2 envelope. V25's smart-delta format is a payload-level feature used by the byte-state API; existing V20 typed packets remain valid under the same envelope semantics.

## V30 fast adaptive layer

V30 adds a fast path beside the V25 exhaustive byte-state encoder. `ChangeProfile` scans a transition once, `StrategyAdvisor` shortlists likely delta families and learns recent winners, and `FastByteStateEncoder` evaluates only that bounded shortlist. The V30 encoder was introduced with wire protocol V3; current releases also support V4 and V5 as described in [Compatibility](COMPATIBILITY.md).

`PartialRepair` adds chunk-hash based repair for receivers that already hold most of the authoritative state. `recovery_v30` compares retained replay, partial repair, and snapshot by estimated payload cost. `runtime` defines bounded operational policy and observability counters.


## Typed codec path (V5)

```text
Typed state -> StateCodec::encode -> adaptive byte encoder -> V5 packet
V5 packet -> bounded decode -> reconstruction -> target hash check
          -> StateCodec::decode -> commit
```

Codec identity and application schema must agree between endpoints. The typed
codec path retains the last committed serialized state for recovery and does
not commit failed serialization or deserialization operations.
See [Codecs](CODECS.md).

## Optional multi-writer CRDT layer

```text
Local CRDT -> full-state envelope -> optional zstd -> byte transport
Received envelope -> bounded decode -> CRDT merge -> local CRDT
```

The `crdt` feature supplies explicit mergeable state types and replica
envelopes. It is independent of authoritative packet sequencing and recovery.
Eventual delivery and valid replica histories are required for convergence.
See [CRDT support](CRDT.md).
