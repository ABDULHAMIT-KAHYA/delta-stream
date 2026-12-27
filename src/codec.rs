use serde::{de::DeserializeOwned, Serialize};

use crate::error::DeltaError;
#[cfg(any(feature = "codec-cbor", feature = "codec-msgpack"))]
const CODEC_MAX_DEPTH: usize = 128;

/// Serializes and deserializes application state independently
/// of the synchronization engine.
///
/// Implementations must produce deterministic bytes for equivalent
/// states when stable state identity and efficient deltas are required.
///
/// CODEC_ID must identify the serialization format and its version.
/// Incompatible serialization changes require a new identifier.
pub trait StateCodec<T>: Send + Sync {
    const CODEC_ID: &'static str;

    /// Serializes application state into bytes.
    fn encode(&self, state: &T) -> Result<Vec<u8>, DeltaError>;

    /// Reconstructs application state from serialized bytes.
    fn decode(&self, bytes: &[u8]) -> Result<T, DeltaError>;
}

/// JSON codec with recursively sorted object keys.
///
/// Array ordering is preserved. This is not a complete
/// RFC 8785 canonical JSON implementation.
#[derive(Debug, Default, Clone, Copy)]
pub struct JsonCodec;

impl<T> StateCodec<T> for JsonCodec
where
    T: Serialize + DeserializeOwned,
{
    const CODEC_ID: &'static str = "delta-stream/json/sorted-objects/v1";

    fn encode(&self, state: &T) -> Result<Vec<u8>, DeltaError> {
        crate::schema::encode_canonical_snapshot(state)
    }

    fn decode(&self, bytes: &[u8]) -> Result<T, DeltaError> {
        Ok(serde_json::from_slice(bytes)?)
    }
}

/// CBOR binary serialization codec.
///
/// Serializes directly through Serde without an intermediate
/// JSON representation.
///
/// Map ordering depends on the application's serialization behavior.
#[cfg(feature = "codec-cbor")]
#[derive(Debug, Default, Clone, Copy)]
pub struct CborCodec;

#[cfg(feature = "codec-cbor")]
impl<T> StateCodec<T> for CborCodec
where
    T: Serialize + DeserializeOwned,
{
    const CODEC_ID: &'static str = "delta-stream/cbor/ciborium/v1";

    fn encode(&self, state: &T) -> Result<Vec<u8>, DeltaError> {
        let mut bytes = Vec::new();

        ciborium::ser::into_writer(state, &mut bytes).map_err(|error| DeltaError::Codec {
            codec: <Self as StateCodec<T>>::CODEC_ID,
            message: error.to_string(),
        })?;

        Ok(bytes)
    }

    fn decode(&self, bytes: &[u8]) -> Result<T, DeltaError> {
        let mut reader = std::io::Cursor::new(bytes);

        let state = ciborium::de::from_reader_with_recursion_limit(&mut reader, CODEC_MAX_DEPTH)
            .map_err(|error| DeltaError::Codec {
                codec: <Self as StateCodec<T>>::CODEC_ID,
                message: error.to_string(),
            })?;

        if reader.position() != bytes.len() as u64 {
            return Err(DeltaError::Codec {
                codec: <Self as StateCodec<T>>::CODEC_ID,
                message: "trailing bytes after CBOR state".into(),
            });
        }

        Ok(state)
    }
}

/// MessagePack binary serialization codec.
///
/// Structs are encoded as named maps rather than positional arrays.
///
/// Map ordering depends on the application's serialization behavior.
#[cfg(feature = "codec-msgpack")]
#[derive(Debug, Default, Clone, Copy)]
pub struct MessagePackCodec;

#[cfg(feature = "codec-msgpack")]
impl<T> StateCodec<T> for MessagePackCodec
where
    T: Serialize + DeserializeOwned,
{
    const CODEC_ID: &'static str = "delta-stream/msgpack/named/v1";

    fn encode(&self, state: &T) -> Result<Vec<u8>, DeltaError> {
        rmp_serde::to_vec_named(state).map_err(|error| DeltaError::Codec {
            codec: <Self as StateCodec<T>>::CODEC_ID,
            message: error.to_string(),
        })
    }

    fn decode(&self, bytes: &[u8]) -> Result<T, DeltaError> {
        let mut reader = std::io::Cursor::new(bytes);

        let state = {
            let mut decoder = rmp_serde::Deserializer::new(&mut reader);
            decoder.set_max_depth(CODEC_MAX_DEPTH);

            T::deserialize(&mut decoder).map_err(|error| DeltaError::Codec {
                codec: <Self as StateCodec<T>>::CODEC_ID,
                message: error.to_string(),
            })?
        };

        if reader.position() != bytes.len() as u64 {
            return Err(DeltaError::Codec {
                codec: <Self as StateCodec<T>>::CODEC_ID,
                message: "trailing bytes after MessagePack state".into(),
            });
        }

        Ok(state)
    }
}
