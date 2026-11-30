use std::fmt::{Display, Formatter};
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::error::application_error::ApplicationError;
use crate::models::identifiers::{LeaderEpoch, Offset, Timestamp};

macro_rules! byte_string {
    ($name:ident) => {
        #[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
        pub struct $name(#[serde(with = "serde_bytes")] Vec<u8>);

        impl $name {
            pub fn new(value: impl Into<Vec<u8>>) -> Self {
                Self(value.into())
            }

            pub fn bytes(&self) -> &[u8] {
                &self.0
            }

            pub fn into_bytes(self) -> Vec<u8> {
                self.0
            }
        }
    };
}
pub(crate) use byte_string;

byte_string!(RecordKey);
byte_string!(RecordPayload);

/// A record a producer wants stored; the partition leader has not assigned it an offset yet.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewRecord {
    pub key: Option<RecordKey>,
    pub payload: RecordPayload,
}

impl NewRecord {
    pub fn new(key: Option<RecordKey>, payload: RecordPayload) -> Self {
        Self { key, payload }
    }

    pub fn size_in_bytes(&self) -> usize {
        self.key.as_ref().map_or(0, |key| key.bytes().len()) + self.payload.bytes().len()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    pub offset: Offset,
    pub leader_epoch: LeaderEpoch,
    pub timestamp: Timestamp,
    pub key: Option<RecordKey>,
    pub payload: RecordPayload,
}

impl Record {
    pub fn size_in_bytes(&self) -> usize {
        self.key.as_ref().map_or(0, |key| key.bytes().len()) + self.payload.bytes().len()
    }

    pub fn stored(new_record: NewRecord, offset: Offset, leader_epoch: LeaderEpoch) -> Self {
        Self {
            offset,
            leader_epoch,
            timestamp: Timestamp::now(),
            key: new_record.key,
            payload: new_record.payload,
        }
    }
}

/// How many replicas must hold a record before the producer is told it was written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Acknowledgement {
    Leader,
    AllInSyncReplicas,
}

impl FromStr for Acknowledgement {
    type Err = ApplicationError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "leader" | "1" => Ok(Self::Leader),
            "all" | "-1" => Ok(Self::AllInSyncReplicas),
            other => Err(ApplicationError::new(format!(
                "Unknown acknowledgement '{other}', expected 'leader' or 'all'"
            ))),
        }
    }
}

impl Display for Acknowledgement {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Leader => "leader",
            Self::AllInSyncReplicas => "all",
        })
    }
}
