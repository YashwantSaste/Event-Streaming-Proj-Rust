use std::sync::Arc;
use std::time::Duration;

use common::models::cluster::ClusterMetadata;
use common::models::record::{NewRecord, Record};
use common::protocol::error_code::ErrorCode;
use common::protocol::replication::ReplicaFetchRequest;
use common::protocol::request::{FetchRequest, ProduceRequest, RequestPayload};
use common::protocol::response::{MetadataResponse, ProduceResponse, ResponsePayload};
use tokio::sync::watch;

use crate::controller::controller_gateway::ControllerGateway;
use crate::controller::controller_service::ClusterConsensus;
use crate::error::BrokerError;
use crate::operations::operations_service::OperationsService;
use crate::operations::traffic_meter::TrafficMeter;
use crate::replication::replica_manager::ReplicaManager;

#[derive(Debug, Clone)]
pub struct RequestLimits {
    /// The longest a request may be held open, whatever wait the sender asked for.
    pub long_poll_limit: Duration,
    pub fetch_max_bytes: usize,
}

/// Hands every request to the part of the broker that answers it.
pub struct RequestRouter {
    cluster: watch::Receiver<Arc<ClusterMetadata>>,
    metadata_is_current: watch::Receiver<bool>,
    replicas: Arc<ReplicaManager>,
    controller: Arc<ControllerGateway>,
    consensus: Arc<ClusterConsensus>,
    operations: Arc<OperationsService>,
    traffic: Arc<TrafficMeter>,
    limits: RequestLimits,
}

impl RequestRouter {
    pub fn new(
        cluster: watch::Receiver<Arc<ClusterMetadata>>,
        replicas: Arc<ReplicaManager>,
        controller: Arc<ControllerGateway>,
        consensus: Arc<ClusterConsensus>,
        operations: Arc<OperationsService>,
        traffic: Arc<TrafficMeter>,
        limits: RequestLimits,
    ) -> Self {
        Self {
            cluster,
            metadata_is_current: consensus.state_is_current(),
            replicas,
            controller,
            consensus,
            operations,
            traffic,
            limits,
        }
    }

    pub async fn route(&self, request: RequestPayload) -> ResponsePayload {
        let answer = self.answer(request).await;
        self.traffic.count_request(answer.is_ok());
        answer.unwrap_or_else(|error| ResponsePayload::Error(error.into()))
    }

    async fn answer(&self, request: RequestPayload) -> Result<ResponsePayload, BrokerError> {
        if Self::is_answered_from_metadata(&request) {
            self.ensure_metadata_is_current()?;
        }
        Ok(match request {
            RequestPayload::Metadata => ResponsePayload::Metadata(self.metadata()),
            RequestPayload::Produce(request) => {
                ResponsePayload::Produce(self.produce(request).await?)
            }
            RequestPayload::Fetch(request) => self.fetch(request).await?,
            RequestPayload::ListOffsets(request) => ResponsePayload::ListOffsets(
                self.replicas
                    .hosted_replica(&request.partition)?
                    .committed_offset_range()?,
            ),
            RequestPayload::Controller(request) => {
                ResponsePayload::Controller(self.controller.handle(request).await?)
            }
            RequestPayload::Operations(request) => {
                ResponsePayload::Operations(self.operations.handle(request)?)
            }
            RequestPayload::ReplicaFetch(request) => self.replica_fetch(request).await?,
            RequestPayload::Consensus(request) => {
                ResponsePayload::Consensus(self.consensus.handle(request))
            }
        })
    }

    /// Client-facing requests are answered from this broker's copy of the cluster metadata.
    /// Controller and inter-broker requests are not: they are what brings that copy up to date.
    fn is_answered_from_metadata(request: &RequestPayload) -> bool {
        matches!(
            request,
            RequestPayload::Metadata
                | RequestPayload::Produce(_)
                | RequestPayload::Fetch(_)
                | RequestPayload::ListOffsets(_)
        )
    }

    fn ensure_metadata_is_current(&self) -> Result<(), BrokerError> {
        if *self.metadata_is_current.borrow() {
            Ok(())
        } else {
            Err(BrokerError::new(
                ErrorCode::BrokerNotReady,
                "The broker is still catching up with the cluster metadata",
            ))
        }
    }

    fn metadata(&self) -> MetadataResponse {
        MetadataResponse {
            controller_id: self.consensus.current_leader(),
            cluster: Arc::clone(&self.cluster.borrow()),
        }
    }

    async fn produce(&self, request: ProduceRequest) -> Result<ProduceResponse, BrokerError> {
        let replication_timeout = self.limited_wait(request.replication_timeout_ms);
        let record_count = request.records.len();
        let record_bytes = request.records.iter().map(NewRecord::size_in_bytes).sum();
        let base_offset = self
            .replicas
            .hosted_replica(&request.partition)?
            .append_as_leader(
                request.records,
                request.acknowledgement,
                replication_timeout,
            )
            .await?;
        self.traffic.count_produced(record_count, record_bytes);
        Ok(ProduceResponse { base_offset })
    }

    async fn fetch(&self, request: FetchRequest) -> Result<ResponsePayload, BrokerError> {
        let fetched = self
            .replicas
            .hosted_replica(&request.partition)?
            .fetch_committed(
                request.offset,
                request.max_records as usize,
                self.limited_bytes(request.max_bytes),
                self.limited_wait(request.max_wait_ms),
            )
            .await?;
        let fetched_bytes = fetched.records.iter().map(Record::size_in_bytes).sum();
        self.traffic
            .count_fetched(fetched.records.len(), fetched_bytes);
        Ok(ResponsePayload::Fetch(fetched))
    }

    async fn replica_fetch(
        &self,
        mut request: ReplicaFetchRequest,
    ) -> Result<ResponsePayload, BrokerError> {
        request.max_bytes = self.limited_bytes(request.max_bytes) as u32;
        let max_wait = self.limited_wait(request.max_wait_ms);
        let response = self
            .replicas
            .hosted_replica(&request.partition)?
            .serve_replica_fetch(&request, max_wait)
            .await?;
        Ok(ResponsePayload::ReplicaFetch(response))
    }

    fn limited_wait(&self, requested_milliseconds: u64) -> Duration {
        Duration::from_millis(requested_milliseconds).min(self.limits.long_poll_limit)
    }

    fn limited_bytes(&self, requested_bytes: u32) -> usize {
        (requested_bytes as usize).min(self.limits.fetch_max_bytes)
    }
}
