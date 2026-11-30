use serde::{Deserialize, Serialize};

use crate::models::identifiers::{Offset, PartitionId, TopicName};
use crate::models::partition::TopicPartition;
use crate::models::record::{Acknowledgement, NewRecord};
use crate::protocol::consensus::ConsensusRequest;
use crate::protocol::controller::ForwardableControllerRequest;
use crate::protocol::operations::OperationsRequest;
use crate::protocol::replication::ReplicaFetchRequest;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Request {
    pub correlation_id: u32,
    pub payload: RequestPayload,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RequestPayload {
    Metadata,
    Produce(ProduceRequest),
    Fetch(FetchRequest),
    ListOffsets(ListOffsetsRequest),
    /// Accepted by every broker and forwarded to the active controller.
    Controller(ForwardableControllerRequest),
    Operations(OperationsRequest),
    ReplicaFetch(ReplicaFetchRequest),
    Consensus(ConsensusRequest),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProduceRequest {
    pub partition: TopicPartition,
    pub records: Vec<NewRecord>,
    pub acknowledgement: Acknowledgement,
    pub replication_timeout_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FetchRequest {
    pub partition: TopicPartition,
    pub offset: Offset,
    pub max_records: u32,
    pub max_bytes: u32,
    pub max_wait_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListOffsetsRequest {
    pub partition: TopicPartition,
}

impl ListOffsetsRequest {
    pub fn new(topic: TopicName, partition_id: PartitionId) -> Self {
        Self {
            partition: TopicPartition::new(topic, partition_id),
        }
    }
}
