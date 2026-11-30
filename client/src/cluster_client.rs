use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::models::cluster::{BrokerAddress, ClusterMetadata};
use common::models::identifiers::{BrokerId, TopicName};
use common::models::partition::TopicPartition;
use common::network::connection_pool::ConnectionPool;
use common::protocol::controller::{
    ControllerRequest, ControllerResponse, ForwardableControllerRequest,
};
use common::protocol::error_code::ErrorCode;
use common::protocol::operations::{OperationsRequest, OperationsResponse};
use common::protocol::protocol_registry::ProtocolRegistry;
use common::protocol::request::RequestPayload;
use common::protocol::response::{MetadataResponse, ResponsePayload};
use common::sync::PoisonTolerantMutex;

use crate::client_configuration::ClientConfiguration;
use crate::client_error::{ClientError, ClientErrorKind};

/// A new topic reaches every broker within moments of its creation, so a topic that is
/// still unknown after a few attempts does not exist and waiting longer would not help.
const UNKNOWN_TOPIC_ATTEMPTS: u32 = 4;

struct CachedMetadata {
    cluster: Arc<ClusterMetadata>,
    fetched_at: Instant,
}

/// Routes requests to the right broker and hides leader changes behind retries.
pub struct ClusterClient {
    configuration: ClientConfiguration,
    connections: ConnectionPool,
    cached_metadata: Mutex<Option<CachedMetadata>>,
    broker_rotation: AtomicUsize,
}

impl ClusterClient {
    pub fn new(
        configuration: ClientConfiguration,
        protocols: &ProtocolRegistry,
    ) -> Result<Self, ClientError> {
        let protocol = protocols.resolve(&configuration.protocol)?;
        Ok(Self {
            connections: ConnectionPool::new(protocol, configuration.connection.clone()),
            configuration,
            cached_metadata: Mutex::new(None),
            broker_rotation: AtomicUsize::new(0),
        })
    }

    pub async fn cluster_metadata(&self) -> Result<Arc<ClusterMetadata>, ClientError> {
        match self.recently_fetched_metadata() {
            Some(cluster) => Ok(cluster),
            None => self.refresh_cluster_metadata().await,
        }
    }

    pub async fn refresh_cluster_metadata(&self) -> Result<Arc<ClusterMetadata>, ClientError> {
        Ok(self.fetch_metadata().await?.cluster)
    }

    /// Asks a broker for the current metadata, including which broker is the active controller.
    pub async fn fetch_metadata(&self) -> Result<MetadataResponse, ClientError> {
        match self.ask_any_broker(RequestPayload::Metadata).await? {
            ResponsePayload::Metadata(metadata) => {
                *self.cached_metadata.acquire() = Some(CachedMetadata {
                    cluster: Arc::clone(&metadata.cluster),
                    fetched_at: Instant::now(),
                });
                Ok(metadata)
            }
            unexpected => Err(ClientError::unexpected_response(&unexpected)),
        }
    }

    pub async fn partition_count(&self, topic: &TopicName) -> Result<u32, ClientError> {
        self.retrying(|| async {
            match self.cluster_metadata().await?.partition_count(topic) {
                0 => Err(ClientError::broker(
                    ErrorCode::UnknownTopicOrPartition,
                    format!("Topic '{topic}' does not exist"),
                )),
                partition_count => Ok(partition_count),
            }
        })
        .await
    }

    /// `broker_wait` is how long the broker itself may hold the request (a long poll or a
    /// replication wait) on top of the normal request timeout.
    pub async fn send_to_partition_leader(
        &self,
        partition: &TopicPartition,
        payload: RequestPayload,
        broker_wait: Duration,
    ) -> Result<ResponsePayload, ClientError> {
        let response_timeout = self.connections.request_timeout() + broker_wait;
        self.retrying(|| async {
            let leader = self.partition_leader(partition).await?;
            let response = self
                .connections
                .send_within(&leader, payload.clone(), response_timeout)
                .await?;
            Self::rejecting_error_response(response)
        })
        .await
    }

    /// Any broker accepts controller requests and relays them to the active controller.
    pub async fn send_to_controller(
        &self,
        request: ControllerRequest,
    ) -> Result<ControllerResponse, ClientError> {
        self.retrying(|| async {
            let payload = RequestPayload::Controller(ForwardableControllerRequest::from_origin(
                request.clone(),
            ));
            match self.ask_any_broker(payload).await? {
                ResponsePayload::Controller(response) => Ok(response),
                unexpected => Err(ClientError::unexpected_response(&unexpected)),
            }
        })
        .await
    }

    /// Asks one particular broker about itself, whether or not it leads anything.
    pub async fn ask_broker(
        &self,
        broker_id: BrokerId,
        request: OperationsRequest,
    ) -> Result<OperationsResponse, ClientError> {
        let address = self.broker_address(broker_id).await?;
        let response = self
            .connections
            .send(&address, RequestPayload::Operations(request))
            .await?;
        match Self::rejecting_error_response(response)? {
            ResponsePayload::Operations(response) => Ok(response),
            unexpected => Err(ClientError::unexpected_response(&unexpected)),
        }
    }

    async fn broker_address(&self, broker_id: BrokerId) -> Result<BrokerAddress, ClientError> {
        let known_address = self
            .cluster_metadata()
            .await?
            .broker_address(broker_id)
            .cloned();
        if let Some(address) = known_address {
            return Ok(address);
        }
        self.refresh_cluster_metadata()
            .await?
            .broker_address(broker_id)
            .cloned()
            .ok_or_else(|| {
                ClientError::new(
                    ClientErrorKind::NotFound,
                    format!("Broker {broker_id} is not part of the cluster"),
                )
            })
    }

    async fn retrying<T, A, F>(&self, mut attempt: A) -> Result<T, ClientError>
    where
        A: FnMut() -> F,
        F: Future<Output = Result<T, ClientError>>,
    {
        let retry_policy = &self.configuration.retry_policy;
        let mut failed_attempts = 0;
        loop {
            match attempt().await {
                Err(error) if self.is_worth_retrying(&error, failed_attempts + 1) => {
                    failed_attempts += 1;
                    tokio::time::sleep(retry_policy.backoff_after(failed_attempts)).await;
                    // Most retriable failures mean leadership moved, so look again before retrying.
                    let _ = self.refresh_cluster_metadata().await;
                }
                outcome => return outcome,
            }
        }
    }

    fn is_worth_retrying(&self, error: &ClientError, failed_attempts: u32) -> bool {
        let max_attempts = self.configuration.retry_policy.max_attempts;
        let attempt_limit = match error.error_code() {
            Some(ErrorCode::UnknownTopicOrPartition) => max_attempts.min(UNKNOWN_TOPIC_ATTEMPTS),
            _ => max_attempts,
        };
        error.is_retriable() && failed_attempts < attempt_limit
    }

    /// Asks one broker after another until one gives a definite answer. A broker that is
    /// unreachable, restarting or cut off from the controller says nothing about the cluster.
    async fn ask_any_broker(
        &self,
        payload: RequestPayload,
    ) -> Result<ResponsePayload, ClientError> {
        let mut last_failure = ClientError::new(
            ClientErrorKind::Network,
            "No broker is configured to connect to",
        );
        for broker in self.brokers_to_try() {
            let answer = self
                .connections
                .send(&broker, payload.clone())
                .await
                .map_err(ClientError::from)
                .and_then(Self::rejecting_error_response);
            match answer {
                Err(failure) if failure.is_retriable() => last_failure = failure,
                definite_answer => return definite_answer,
            }
        }
        Err(last_failure)
    }

    async fn partition_leader(
        &self,
        partition: &TopicPartition,
    ) -> Result<BrokerAddress, ClientError> {
        let cluster = self.cluster_metadata().await?;
        let metadata = cluster.partition(partition).ok_or_else(|| {
            ClientError::broker(
                ErrorCode::UnknownTopicOrPartition,
                format!("Partition {partition} does not exist"),
            )
        })?;
        metadata
            .leader
            .and_then(|leader| cluster.broker_address(leader))
            .cloned()
            .ok_or_else(|| {
                ClientError::broker(
                    ErrorCode::NotLeaderForPartition,
                    format!("Partition {partition} currently has no leader"),
                )
            })
    }

    /// Known live brokers first, then the bootstrap servers, starting at a different broker each time.
    fn brokers_to_try(&self) -> Vec<BrokerAddress> {
        let mut brokers: Vec<BrokerAddress> = self
            .cached_metadata
            .acquire()
            .as_ref()
            .map(|cached| {
                let live_brokers = cached.cluster.brokers.values();
                live_brokers
                    .filter(|broker| broker.is_alive)
                    .map(|broker| broker.address.clone())
                    .collect()
            })
            .unwrap_or_default();
        for bootstrap_server in &self.configuration.bootstrap_servers {
            if !brokers.contains(bootstrap_server) {
                brokers.push(bootstrap_server.clone());
            }
        }

        if !brokers.is_empty() {
            let first = self.broker_rotation.fetch_add(1, Ordering::Relaxed) % brokers.len();
            brokers.rotate_left(first);
        }
        brokers
    }

    fn recently_fetched_metadata(&self) -> Option<Arc<ClusterMetadata>> {
        self.cached_metadata
            .acquire()
            .as_ref()
            .filter(|cached| cached.fetched_at.elapsed() < self.configuration.metadata_max_age)
            .map(|cached| Arc::clone(&cached.cluster))
    }

    fn rejecting_error_response(response: ResponsePayload) -> Result<ResponsePayload, ClientError> {
        match response {
            ResponsePayload::Error(error) => Err(error.into()),
            accepted => Ok(accepted),
        }
    }
}
