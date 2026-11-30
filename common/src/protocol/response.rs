use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::models::cluster::ClusterMetadata;
use crate::models::identifiers::{BrokerId, Offset};
use crate::models::record::Record;
use crate::protocol::consensus::ConsensusResponse;
use crate::protocol::controller::ControllerResponse;
use crate::protocol::error_code::ErrorCode;
use crate::protocol::operations::OperationsResponse;
use crate::protocol::replication::ReplicaFetchResponse;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Response {
    pub correlation_id: u32,
    pub payload: ResponsePayload,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ResponsePayload {
    Metadata(MetadataResponse),
    Produce(ProduceResponse),
    Fetch(FetchResponse),
    ListOffsets(ListOffsetsResponse),
    Controller(ControllerResponse),
    Operations(OperationsResponse),
    ReplicaFetch(ReplicaFetchResponse),
    Consensus(ConsensusResponse),
    Error(ErrorResponse),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataResponse {
    pub controller_id: Option<BrokerId>,
    pub cluster: Arc<ClusterMetadata>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProduceResponse {
    /// Offset of the first record of the batch; the rest follow consecutively.
    pub base_offset: Offset,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FetchResponse {
    pub records: Vec<Record>,
    pub high_watermark: Offset,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListOffsetsResponse {
    pub earliest: Offset,
    /// One past the last record that consumers are allowed to read.
    pub latest: Offset,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorResponse {
    pub code: ErrorCode,
    pub message: String,
}
