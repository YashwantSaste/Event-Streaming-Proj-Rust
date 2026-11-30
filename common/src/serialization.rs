use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::error::protocol_error::ProtocolError;

/// Compact, non-self-describing encoding used for the default wire protocol and for files on disk.
pub struct CompactBinary;

impl CompactBinary {
    pub fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, ProtocolError> {
        postcard::to_stdvec(value)
            .map_err(|error| ProtocolError::with_cause("Failed to encode binary value", error))
    }

    pub fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, ProtocolError> {
        postcard::from_bytes(bytes)
            .map_err(|error| ProtocolError::with_cause("Failed to decode binary value", error))
    }
}
