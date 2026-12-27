use serde::{de::DeserializeOwned, Deserialize, Serialize};

use super::{CrdtDecodeConfig, CrdtError, ReplicaId};

const MAGIC: [u8; 3] = *b"DSC";
const VERSION: u8 = 1;
const HEADER_LEN: usize = 13;
const COMPRESSION_NONE: u8 = 0;
#[cfg(feature = "zstd-compression")]
const COMPRESSION_ZSTD: u8 = 1;

/// Transport-independent CRDT message envelope.
///
/// The payload is currently complete state. The enum is intentionally non-exhaustive
/// so a native delta-CRDT payload can be added later without changing the envelope.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CrdtEnvelope<T> {
    pub source: ReplicaId,
    pub message_id: u64,
    pub payload: CrdtPayload<T>,
}

/// Payload carried by a CRDT envelope.
#[non_exhaustive]
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum CrdtPayload<T> {
    FullState(T),
}

/// Compression choice for CRDT envelope encoding.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CrdtCompression {
    None,
    #[cfg(feature = "zstd-compression")]
    Zstd {
        level: i32,
    },
}

/// Encoding options for CRDT envelopes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CrdtEncodeConfig {
    pub compression: CrdtCompression,
}

impl Default for CrdtEncodeConfig {
    fn default() -> Self {
        Self {
            compression: CrdtCompression::None,
        }
    }
}

/// Encodes a CRDT envelope without compression.
pub fn encode_crdt_envelope<T: Serialize>(
    envelope: &CrdtEnvelope<T>,
) -> Result<Vec<u8>, CrdtError> {
    encode_crdt_envelope_with_config(envelope, CrdtEncodeConfig::default())
}

/// Encodes a CRDT envelope with caller-selected compression.
pub fn encode_crdt_envelope_with_config<T: Serialize>(
    envelope: &CrdtEnvelope<T>,
    config: CrdtEncodeConfig,
) -> Result<Vec<u8>, CrdtError> {
    let payload = serde_json::to_vec(envelope).map_err(CrdtError::Serialization)?;
    let (compression, payload) = match config.compression {
        CrdtCompression::None => (COMPRESSION_NONE, payload),
        #[cfg(feature = "zstd-compression")]
        CrdtCompression::Zstd { level } => {
            let compressed = zstd::bulk::compress(&payload, level)
                .map_err(|e| CrdtError::Compression(e.to_string()))?;
            (COMPRESSION_ZSTD, compressed)
        }
    };
    encode_wire_payload(compression, payload)
}

/// Decodes a CRDT envelope after enforcing encoded and decompressed size limits.
pub fn decode_crdt_envelope<T: DeserializeOwned>(
    bytes: &[u8],
    config: CrdtDecodeConfig,
) -> Result<CrdtEnvelope<T>, CrdtError> {
    if bytes.len() > config.max_encoded_bytes {
        return Err(CrdtError::EncodedValueTooLarge {
            limit: config.max_encoded_bytes,
            actual: bytes.len(),
        });
    }
    let (compression, payload) = decode_wire_payload(bytes)?;
    let logical = match compression {
        COMPRESSION_NONE => {
            if payload.len() > config.max_encoded_bytes {
                return Err(CrdtError::DecodedValueTooLarge {
                    limit: config.max_encoded_bytes,
                    actual: Some(payload.len()),
                });
            }
            payload.to_vec()
        }
        #[cfg(feature = "zstd-compression")]
        COMPRESSION_ZSTD => zstd::bulk::decompress(payload, config.max_encoded_bytes)
            .map_err(|e| CrdtError::Compression(e.to_string()))?,
        value => return Err(CrdtError::UnsupportedCompression(value)),
    };
    serde_json::from_slice(&logical).map_err(CrdtError::Deserialization)
}

fn encode_wire_payload(compression: u8, payload: Vec<u8>) -> Result<Vec<u8>, CrdtError> {
    let payload_len = u64::try_from(payload.len())
        .map_err(|_| CrdtError::InvalidEnvelope("payload too large".into()))?;
    let mut out = Vec::with_capacity(HEADER_LEN + payload.len());
    out.extend_from_slice(&MAGIC);
    out.push(VERSION);
    out.push(compression);
    out.extend_from_slice(&payload_len.to_le_bytes());
    out.extend_from_slice(&payload);
    Ok(out)
}

fn decode_wire_payload(bytes: &[u8]) -> Result<(u8, &[u8]), CrdtError> {
    if bytes.len() < HEADER_LEN {
        return Err(CrdtError::InvalidEnvelope(
            "CRDT envelope shorter than header".into(),
        ));
    }
    if bytes[0..3] != MAGIC {
        return Err(CrdtError::InvalidEnvelope("bad CRDT envelope magic".into()));
    }
    if bytes[3] != VERSION {
        return Err(CrdtError::InvalidEnvelope(format!(
            "unsupported CRDT envelope version {}",
            bytes[3]
        )));
    }
    let payload_len = u64::from_le_bytes(
        bytes[5..13]
            .try_into()
            .map_err(|_| CrdtError::InvalidEnvelope("truncated payload length".into()))?,
    );
    let payload_len = usize::try_from(payload_len)
        .map_err(|_| CrdtError::InvalidEnvelope("payload length too large".into()))?;
    let expected_len = HEADER_LEN
        .checked_add(payload_len)
        .ok_or_else(|| CrdtError::InvalidEnvelope("payload length overflow".into()))?;
    if bytes.len() != expected_len {
        return Err(CrdtError::InvalidEnvelope(
            "CRDT envelope payload length mismatch".into(),
        ));
    }
    Ok((bytes[4], &bytes[HEADER_LEN..]))
}
