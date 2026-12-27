use crate::error::DeltaError;

const MAGIC: [u8; 2] = *b"DS";
pub const MIN_WIRE_VERSION: u8 = 2;
pub const WIRE_VERSION: u8 = 5;
pub const DEFAULT_WIRE_VERSION: u8 = 3;
const HEADER_LEN: usize = 46;
const V5_HEADER_LEN: usize = 54;
const CHECKSUM_OFFSET: usize = 38;
const CHECKSUM_END: usize = 42;

pub const FLAG_COMPRESSED_ZSTD: u16 = 1 << 0;
pub const KNOWN_FLAGS: u16 = FLAG_COMPRESSED_ZSTD;
pub const MAX_WIRE_PAYLOAD: usize = 64 * 1024 * 1024;
pub const MAX_LOGICAL_PAYLOAD: usize = 64 * 1024 * 1024;

/// Packet decoding limits used for untrusted transport bytes.
///
/// [`Packet::from_bytes`] uses [`DecodeConfig::default`]. Use
/// [`Packet::from_bytes_with_config`] when an integration needs tighter limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecodeConfig {
    /// Maximum total encoded packet size, including the wire header.
    pub max_packet_bytes: usize,
    /// Maximum logical payload size after decompression.
    pub max_decompressed_bytes: usize,
}

impl Default for DecodeConfig {
    fn default() -> Self {
        Self {
            max_packet_bytes: V5_HEADER_LEN + MAX_WIRE_PAYLOAD,
            max_decompressed_bytes: MAX_LOGICAL_PAYLOAD,
        }
    }
}

/// Identifies whether a packet carries a full snapshot or a delta from a prior sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PacketKind {
    Snapshot = 1,
    Delta = 2,
}

/// A DeltaStream wire packet.
///
/// Packets are produced by [`crate::Publisher::update`] or [`crate::Publisher::encode`]
/// and consumed by [`crate::Subscriber::apply`] or [`crate::Subscriber::receive`]. A
/// packet is either a self-contained snapshot or a delta that names the sequence and
/// state hash it depends on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Packet {
    pub kind: PacketKind,
    pub flags: u16,
    pub sequence: u64,
    pub base_sequence: u64,
    pub base_hash: u64,
    pub schema_hash: u64,
    pub payload: Vec<u8>,
    /// Present only for V5 packets. Zero is a valid hash.
    pub target_hash: Option<u64>,
}

impl Packet {
    pub fn snapshot(sequence: u64, state_hash: u64, schema_hash: u64, payload: Vec<u8>) -> Self {
        Self {
            kind: PacketKind::Snapshot,
            flags: 0,
            sequence,
            base_sequence: 0,
            base_hash: state_hash,
            schema_hash,
            payload,
            target_hash: None,
        }
    }

    pub fn delta(
        sequence: u64,
        base_sequence: u64,
        base_hash: u64,
        schema_hash: u64,
        payload: Vec<u8>,
    ) -> Self {
        Self {
            kind: PacketKind::Delta,
            flags: 0,
            sequence,
            base_sequence,
            base_hash,
            schema_hash,
            payload,
            target_hash: None,
        }
    }

    /// Enables V5 target-state integrity on this packet.
    pub fn with_target_hash(mut self, target_hash: u64) -> Self {
        self.target_hash = Some(target_hash);
        self
    }

    /// Default serialization version for this packet.
    pub fn wire_version(&self) -> u8 {
        if self.target_hash.is_some() {
            5
        } else {
            DEFAULT_WIRE_VERSION
        }
    }

    pub(crate) fn header_len(version: u8) -> usize {
        if version == 5 {
            V5_HEADER_LEN
        } else {
            HEADER_LEN
        }
    }

    pub fn encoded_len(&self) -> usize {
        Self::header_len(self.wire_version()) + self.payload.len()
    }

    pub fn encoded_len_with_version(&self, version: u8) -> Result<usize, DeltaError> {
        self.validate_version(version)?;
        Ok(Self::header_len(version) + self.payload.len())
    }

    fn validate_version(&self, version: u8) -> Result<(), DeltaError> {
        if !(MIN_WIRE_VERSION..=WIRE_VERSION).contains(&version) {
            return Err(DeltaError::ProtocolVersionRange {
                received: version,
                min_supported: MIN_WIRE_VERSION,
                max_supported: WIRE_VERSION,
            });
        }
        match (version, self.target_hash) {
            (5, None) => Err(DeltaError::InvalidPacket(
                "V5 requires a target hash".into(),
            )),
            (2..=4, Some(_)) => Err(DeltaError::InvalidPacket(
                "cannot discard V5 target hash".into(),
            )),
            _ => Ok(()),
        }
    }

    pub(crate) fn verify_target_hash(&self, actual: u64) -> Result<(), DeltaError> {
        if let Some(expected) = self.target_hash {
            if expected != actual {
                return Err(DeltaError::TargetHashMismatch { expected, actual });
            }
        }
        Ok(())
    }

    pub fn is_compressed(&self) -> bool {
        self.flags & FLAG_COMPRESSED_ZSTD != 0
    }

    pub fn payload_checksum(&self) -> u32 {
        crc32fast::hash(&self.payload)
    }

    fn wire_checksum(version: u8, bytes: &[u8]) -> u32 {
        if version < 4 {
            return crc32fast::hash(&bytes[HEADER_LEN..]);
        }

        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&bytes[..CHECKSUM_OFFSET]);
        hasher.update(&bytes[CHECKSUM_END..]);
        hasher.finalize()
    }

    /// Return a zstd-compressed copy when it is materially smaller.
    /// The original packet is returned when compression does not pay for itself.
    pub fn zstd_candidate(&self, level: i32, min_savings: usize) -> Result<Self, DeltaError> {
        match self.try_zstd_candidate(level, min_savings)? {
            Some(packet) => Ok(packet),
            None => Ok(self.clone()),
        }
    }

    pub(crate) fn try_zstd_candidate(
        &self,
        level: i32,
        min_savings: usize,
    ) -> Result<Option<Self>, DeltaError> {
        if self.is_compressed() || self.payload.len() < 64 {
            return Ok(None);
        }

        let compressed = zstd::bulk::compress(&self.payload, level)
            .map_err(|e| DeltaError::Compression(e.to_string()))?;

        if compressed.len().saturating_add(min_savings) >= self.payload.len() {
            return Ok(None);
        }

        Ok(Some(Self {
            kind: self.kind,
            flags: self.flags | FLAG_COMPRESSED_ZSTD,
            sequence: self.sequence,
            base_sequence: self.base_sequence,
            base_hash: self.base_hash,
            schema_hash: self.schema_hash,
            payload: compressed,
            target_hash: self.target_hash,
        }))
    }

    pub fn logical_payload(&self) -> Result<Vec<u8>, DeltaError> {
        self.logical_payload_with_config(&DecodeConfig::default())
    }

    pub fn logical_payload_with_config(
        &self,
        config: &DecodeConfig,
    ) -> Result<Vec<u8>, DeltaError> {
        if !self.is_compressed() {
            if self.payload.len() > config.max_decompressed_bytes {
                return Err(DeltaError::DecompressedPayloadTooLarge {
                    limit: config.max_decompressed_bytes,
                    actual: Some(self.payload.len()),
                });
            }
            return Ok(self.payload.clone());
        }
        zstd::bulk::decompress(&self.payload, config.max_decompressed_bytes)
            .map_err(|e| DeltaError::Compression(e.to_string()))
    }

    /// Serializes this packet into the DeltaStream wire format.
    /// The returned bytes are transport-independent and include the packet header,
    /// payload length, and version-specific CRC32 checksum.
    pub fn to_bytes(&self) -> Result<Vec<u8>, DeltaError> {
        self.encode()
    }

    /// Decodes a packet from the DeltaStream wire format with safe default limits.
    ///
    /// This validates the magic bytes, wire version, packet kind, flags, payload length,
    /// and CRC32 checksum before returning a packet.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, DeltaError> {
        Self::decode_with_config(bytes, &DecodeConfig::default())
    }

    /// Decodes a packet from bytes with caller-provided size limits.
    pub fn from_bytes_with_config(bytes: &[u8], config: &DecodeConfig) -> Result<Self, DeltaError> {
        Self::decode_with_config(bytes, config)
    }

    pub(crate) fn validate_wire(&self) -> Result<u32, DeltaError> {
        Self::validate_metadata(self.kind, self.flags, self.sequence, self.base_sequence)?;

        if self.kind == PacketKind::Snapshot
            && self.target_hash.is_some_and(|hash| hash != self.base_hash)
        {
            return Err(DeltaError::InvalidPacket(
                "snapshot target hash must match state hash".into(),
            ));
        }
        if self.payload.len() > MAX_WIRE_PAYLOAD {
            return Err(DeltaError::PacketTooLarge {
                limit: Self::header_len(self.wire_version()) + MAX_WIRE_PAYLOAD,
                actual: self.encoded_len(),
            });
        }

        u32::try_from(self.payload.len())
            .map_err(|_| DeltaError::InvalidPacket("payload too large".into()))
    }
    fn validate_metadata(
        kind: PacketKind,
        flags: u16,
        sequence: u64,
        base_sequence: u64,
    ) -> Result<(), DeltaError> {
        if flags & !KNOWN_FLAGS != 0 {
            return Err(DeltaError::InvalidPacket("unknown packet flags".into()));
        }

        match kind {
            PacketKind::Snapshot if base_sequence != 0 => Err(DeltaError::InvalidPacket(
                "snapshot base sequence must be zero".into(),
            )),
            PacketKind::Delta if base_sequence >= sequence => Err(DeltaError::InvalidPacket(
                "delta sequence must exceed base sequence".into(),
            )),
            _ => Ok(()),
        }
    }

    pub(crate) fn validate_with_config(&self, config: &DecodeConfig) -> Result<(), DeltaError> {
        self.validate_wire()?;

        let actual = self.encoded_len();

        if actual > config.max_packet_bytes {
            return Err(DeltaError::PacketTooLarge {
                limit: config.max_packet_bytes,
                actual,
            });
        }

        Ok(())
    }
    /// Serializes this packet into the DeltaStream wire format.
    pub fn encode(&self) -> Result<Vec<u8>, DeltaError> {
        self.encode_with_version(self.wire_version())
    }

    /// Versions 2 and 3 checksum the payload; versions 4 and 5 also cover the header.
    pub fn encode_with_version(&self, version: u8) -> Result<Vec<u8>, DeltaError> {
        self.validate_version(version)?;

        let payload_len = self.validate_wire()?;
        let mut out = Vec::with_capacity(self.encoded_len_with_version(version)?);
        out.extend_from_slice(&MAGIC);
        out.push(version);
        out.push(self.kind as u8);
        out.extend_from_slice(&self.flags.to_le_bytes());
        out.extend_from_slice(&self.sequence.to_le_bytes());
        out.extend_from_slice(&self.base_sequence.to_le_bytes());
        out.extend_from_slice(&self.base_hash.to_le_bytes());
        out.extend_from_slice(&self.schema_hash.to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes());
        out.extend_from_slice(&payload_len.to_le_bytes());
        if let Some(hash) = self.target_hash {
            out.extend_from_slice(&hash.to_le_bytes());
        }
        out.extend_from_slice(&self.payload);

        let checksum = Self::wire_checksum(version, &out);
        out[CHECKSUM_OFFSET..CHECKSUM_END].copy_from_slice(&checksum.to_le_bytes());
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, DeltaError> {
        Self::decode_with_config(bytes, &DecodeConfig::default())
    }

    pub fn decode_with_config(bytes: &[u8], config: &DecodeConfig) -> Result<Self, DeltaError> {
        let limit = config
            .max_packet_bytes
            .min(V5_HEADER_LEN + MAX_WIRE_PAYLOAD);

        if bytes.len() > limit {
            return Err(DeltaError::PacketTooLarge {
                limit,
                actual: bytes.len(),
            });
        }

        if bytes.len() < HEADER_LEN {
            return Err(DeltaError::InvalidPacket(
                "packet shorter than header".into(),
            ));
        }

        if bytes[0..2] != MAGIC {
            return Err(DeltaError::InvalidPacket("bad magic".into()));
        }

        let version = bytes[2];
        if !(MIN_WIRE_VERSION..=WIRE_VERSION).contains(&version) {
            return Err(DeltaError::ProtocolVersionRange {
                received: version,
                min_supported: MIN_WIRE_VERSION,
                max_supported: WIRE_VERSION,
            });
        }

        let header_len = Self::header_len(version);
        let limit = config.max_packet_bytes.min(header_len + MAX_WIRE_PAYLOAD);
        if bytes.len() > limit {
            return Err(DeltaError::PacketTooLarge {
                limit,
                actual: bytes.len(),
            });
        }
        if bytes.len() < header_len {
            return Err(DeltaError::InvalidPacket(
                "packet shorter than versioned header".into(),
            ));
        }

        let kind = match bytes[3] {
            1 => PacketKind::Snapshot,
            2 => PacketKind::Delta,
            value => {
                return Err(DeltaError::InvalidPacket(format!(
                    "unknown packet kind {value}"
                )))
            }
        };

        let flags = u16::from_le_bytes(
            bytes[4..6]
                .try_into()
                .map_err(|_| DeltaError::InvalidPacket("truncated flags".into()))?,
        );

        let sequence = u64::from_le_bytes(
            bytes[6..14]
                .try_into()
                .map_err(|_| DeltaError::InvalidPacket("truncated sequence".into()))?,
        );

        let base_sequence = u64::from_le_bytes(
            bytes[14..22]
                .try_into()
                .map_err(|_| DeltaError::InvalidPacket("truncated base sequence".into()))?,
        );

        Self::validate_metadata(kind, flags, sequence, base_sequence)?;

        let base_hash = u64::from_le_bytes(
            bytes[22..30]
                .try_into()
                .map_err(|_| DeltaError::InvalidPacket("truncated base hash".into()))?,
        );

        let schema_hash = u64::from_le_bytes(
            bytes[30..38]
                .try_into()
                .map_err(|_| DeltaError::InvalidPacket("truncated schema hash".into()))?,
        );

        let checksum = u32::from_le_bytes(
            bytes[38..42]
                .try_into()
                .map_err(|_| DeltaError::InvalidPacket("truncated checksum".into()))?,
        );

        let payload_len = u32::from_le_bytes(
            bytes[42..46]
                .try_into()
                .map_err(|_| DeltaError::InvalidPacket("truncated payload length".into()))?,
        ) as usize;

        let expected_len = header_len
            .checked_add(payload_len)
            .ok_or_else(|| DeltaError::InvalidPacket("packet length arithmetic overflow".into()))?;

        if expected_len > limit {
            return Err(DeltaError::PacketTooLarge {
                limit,
                actual: expected_len,
            });
        }

        if bytes.len() != expected_len {
            return Err(DeltaError::InvalidPacket("payload length mismatch".into()));
        }

        let payload = &bytes[header_len..];
        let actual = Self::wire_checksum(version, bytes);

        if actual != checksum {
            return Err(DeltaError::ChecksumMismatch {
                expected: checksum,
                actual,
            });
        }

        let target_hash = if version == 5 {
            Some(u64::from_le_bytes(bytes[46..54].try_into().map_err(
                |_| DeltaError::InvalidPacket("truncated target hash".into()),
            )?))
        } else {
            None
        };
        if kind == PacketKind::Snapshot && target_hash.is_some_and(|hash| hash != base_hash) {
            return Err(DeltaError::InvalidPacket(
                "snapshot target hash must match state hash".into(),
            ));
        }

        Ok(Self {
            kind,
            flags,
            sequence,
            base_sequence,
            base_hash,
            schema_hash,
            payload: payload.to_vec(),
            target_hash,
        })
    }
}
