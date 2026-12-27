# Security

## Status

DeltaStream 0.33.0 is a public-preview library. No independent professional
security audit is claimed. It must not be treated as a cryptographic
security boundary.

## Defensive behavior

The authoritative synchronization paths include:

- Wire version, metadata, and known-flag validation.
- CRC32 corruption detection (payload in V2/V3; header and payload in V4/V5).
- Schema, sequence, and base-state validation.
- V5 reconstructed-state hash verification before commit.
- Duplicate/stale packet suppression and explicit recovery.
- Configurable encoded-packet and decompressed-payload limits.
- Bounded byte-level reconstruction and rejection of malformed deltas.
- Transactional state/sequence preservation on rejected decoder updates.
- Malformed-input, property-based, fault-simulation, and fuzz test coverage.

Default packet limits are 64 MiB of encoded payload plus the applicable
header, and 64 MiB of decompressed payload. Configure tighter limits with
`DecodeConfig` for the expected workload.

## Codec and CRDT limits

Built-in codecs have recursion protection and reject malformed/trailing
serialized input. These checks are not a universal memory or execution-time
budget; custom codecs must enforce appropriate limits themselves.
Publisher serialization may allocate before encoded-size checks.

The separate CRDT envelope path uses `CrdtDecodeConfig` for encoded and
decompressed input limits. CRDT tombstones can grow with removals; the
current implementation does not provide causal tombstone collection.

See [Codecs](CODECS.md) and [CRDT support](CRDT.md).

## Integrity is not authentication

CRC32 and state hashes (including FNV-1a) detect accidental corruption and
state divergence. They do not provide authentication, confidentiality,
or protection against an adversary able to construct packets.

Use appropriate authenticated and encrypted transports, enforce application
authorization, restrict trusted replica identities, and impose deployment
resource limits. Do not rely on DeltaStream alone to guarantee delivery.

## Reporting vulnerabilities

Do not publish sensitive vulnerability details in a public issue. If GitHub
private vulnerability reporting is enabled, use the repository's
[security advisories](https://github.com/ABDULHAMIT-KAHYA/delta-stream/security/advisories)
page to report privately. Otherwise, contact the maintainer privately and
request a secure reporting channel before sharing technical details.

Provide the affected version, feature flags, a minimal reproduction, and
the expected and observed behavior. Do not include credentials or private
production data.
