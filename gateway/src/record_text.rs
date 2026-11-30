use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use common::models::identifiers::{Offset, PartitionId, Timestamp, TopicName};
use common::models::partition::TopicPartition;
use common::models::record::{NewRecord, Record, RecordKey, RecordPayload};
use serde::{Deserialize, Serialize};

use crate::api_error::ApiError;

/// How the bytes of a key and value travel inside JSON: as they are when they are text,
/// Base64 otherwise.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TextEncoding {
    #[default]
    Text,
    Base64,
}

impl TextEncoding {
    fn decode(self, text: &str) -> Result<Vec<u8>, ApiError> {
        match self {
            Self::Text => Ok(text.as_bytes().to_vec()),
            Self::Base64 => BASE64
                .decode(text)
                .map_err(|error| ApiError::invalid_request(format!("Invalid Base64: {error}"))),
        }
    }

    fn encode(self, bytes: &[u8]) -> String {
        match self {
            Self::Text => String::from_utf8_lossy(bytes).into_owned(),
            Self::Base64 => BASE64.encode(bytes),
        }
    }
}

/// A record as a producer writes it in a request.
#[derive(Debug, Deserialize)]
pub struct RecordToProduce {
    pub key: Option<String>,
    pub value: String,
    #[serde(default)]
    pub encoding: TextEncoding,
    /// Left out, the partition is chosen from the key.
    pub partition: Option<PartitionId>,
}

impl RecordToProduce {
    pub fn into_new_record(self) -> Result<(Option<PartitionId>, NewRecord), ApiError> {
        let key = self
            .key
            .map(|key| self.encoding.decode(&key).map(RecordKey::new))
            .transpose()?;
        let payload = RecordPayload::new(self.encoding.decode(&self.value)?);
        Ok((self.partition, NewRecord::new(key, payload)))
    }
}

/// A stored record as a consumer reads it in a response.
#[derive(Debug, Serialize)]
pub struct StoredRecordView {
    pub topic: TopicName,
    pub partition: PartitionId,
    pub offset: Offset,
    pub timestamp: Timestamp,
    pub key: Option<String>,
    pub value: String,
    pub encoding: TextEncoding,
}

impl StoredRecordView {
    pub fn of(partition: &TopicPartition, record: &Record) -> Self {
        let key_bytes = record.key.as_ref().map(RecordKey::bytes);
        let is_text = std::str::from_utf8(record.payload.bytes()).is_ok()
            && key_bytes.is_none_or(|key| std::str::from_utf8(key).is_ok());
        let encoding = if is_text {
            TextEncoding::Text
        } else {
            TextEncoding::Base64
        };

        Self {
            topic: partition.topic.clone(),
            partition: partition.partition_id,
            offset: record.offset,
            timestamp: record.timestamp,
            key: key_bytes.map(|key| encoding.encode(key)),
            value: encoding.encode(record.payload.bytes()),
            encoding,
        }
    }
}

#[cfg(test)]
mod tests {
    use common::models::identifiers::LeaderEpoch;

    use super::*;

    fn stored(key: Option<&[u8]>, payload: &[u8]) -> StoredRecordView {
        let partition = TopicPartition::new("orders".parse().unwrap(), PartitionId::new(0));
        let record = Record {
            offset: Offset::new(7),
            leader_epoch: LeaderEpoch::default(),
            timestamp: Timestamp::new(1),
            key: key.map(RecordKey::new),
            payload: RecordPayload::new(payload),
        };
        StoredRecordView::of(&partition, &record)
    }

    #[test]
    fn text_is_shown_as_text_and_other_bytes_as_base64() {
        let text = stored(Some(b"customer-7"), "paid €5".as_bytes());
        let binary = stored(Some(b"customer-7"), &[0xff, 0x00, 0x10]);

        assert_eq!(
            (text.encoding, text.value.as_str()),
            (TextEncoding::Text, "paid €5")
        );
        assert_eq!(text.key.as_deref(), Some("customer-7"));
        assert_eq!(
            (binary.encoding, binary.value.as_str()),
            (TextEncoding::Base64, "/wAQ")
        );
        assert_eq!(binary.key.as_deref(), Some("Y3VzdG9tZXItNw=="));
    }

    #[test]
    fn a_produced_record_carries_exactly_the_bytes_its_encoding_describes() {
        let from_base64 = RecordToProduce {
            key: None,
            value: "/wAQ".to_string(),
            encoding: TextEncoding::Base64,
            partition: Some(PartitionId::new(2)),
        };
        let malformed = RecordToProduce {
            key: None,
            value: "not base64!".to_string(),
            encoding: TextEncoding::Base64,
            partition: None,
        };

        let (partition, record) = from_base64.into_new_record().unwrap();

        assert_eq!(partition, Some(PartitionId::new(2)));
        assert_eq!(record.payload.bytes(), [0xff, 0x00, 0x10]);
        assert!(malformed.into_new_record().is_err());
    }
}
