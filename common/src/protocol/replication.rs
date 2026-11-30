use serde::{Deserialize, Serialize};

use crate::models::identifiers::{BrokerId, LeaderEpoch, Offset};
use crate::models::partition::TopicPartition;
use crate::models::record::Record;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaFetchRequest {
    pub partition: TopicPartition,
    pub replica_id: BrokerId,
    /// The leader epoch the follower believes is current; a mismatch means one side has stale metadata.
    pub leader_epoch: LeaderEpoch,
    pub fetch_offset: Offset,
    /// Epoch of the follower's last record, which lets the leader detect a diverged log.
    pub last_fetched_epoch: Option<LeaderEpoch>,
    pub max_bytes: u32,
    pub max_wait_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpochEndOffset {
    pub epoch: LeaderEpoch,
    pub end_offset: Offset,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReplicaFetchResponse {
    Records {
        records: Vec<Record>,
        high_watermark: Offset,
    },
    /// The follower holds records the leader never had and must truncate before fetching again.
    Diverged(EpochEndOffset),
}
