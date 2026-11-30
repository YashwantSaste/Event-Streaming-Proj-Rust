use std::sync::Arc;

use common::logging::logger::Logger;
use common::models::cluster::ClusterMetadata;
use common::models::identifiers::BrokerId;
use common::network::connection_pool::ConnectionPool;
use common::protocol::error_code::ErrorCode;
use common::protocol::replication::{ReplicaFetchRequest, ReplicaFetchResponse};
use common::protocol::request::RequestPayload;
use common::protocol::response::ResponsePayload;
use tokio::sync::watch;

use crate::error::BrokerError;
use crate::replication::partition_replica::PartitionReplica;
use crate::replication::replica_manager::ReplicationSettings;

/// Keeps one follower replica identical to its leader by continuously copying the leader's log.
pub struct ReplicaFetcher {
    pub replica: Arc<PartitionReplica>,
    pub broker_id: BrokerId,
    pub cluster: watch::Receiver<Arc<ClusterMetadata>>,
    pub peers: Arc<ConnectionPool>,
    pub settings: ReplicationSettings,
    pub logger: Arc<dyn Logger>,
}

impl ReplicaFetcher {
    pub async fn run(self) {
        loop {
            if let Err(error) = self.fetch_from_leader().await {
                self.logger.debug(&format!(
                    "Replica {} could not fetch from its leader: {error}",
                    self.replica.partition()
                ));
                tokio::time::sleep(self.settings.retry_backoff).await;
            }
        }
    }

    async fn fetch_from_leader(&self) -> Result<(), BrokerError> {
        let Some(position) = self.replica.fetch_position() else {
            tokio::time::sleep(self.settings.retry_backoff).await;
            return Ok(());
        };
        let leader_address = self
            .cluster
            .borrow()
            .broker_address(position.leader)
            .cloned()
            .ok_or_else(|| {
                BrokerError::new(
                    ErrorCode::NotLeaderForPartition,
                    format!("Leader broker {} has no known address", position.leader),
                )
            })?;

        let fetch_max_wait = self.settings.fetch_max_wait;
        let request = RequestPayload::ReplicaFetch(ReplicaFetchRequest {
            partition: self.replica.partition().clone(),
            replica_id: self.broker_id,
            leader_epoch: position.leader_epoch,
            fetch_offset: position.fetch_offset,
            last_fetched_epoch: position.last_fetched_epoch,
            max_bytes: self.settings.fetch_max_bytes,
            max_wait_ms: u64::try_from(fetch_max_wait.as_millis()).unwrap_or(u64::MAX),
        });
        let response_timeout = self.peers.request_timeout() + fetch_max_wait;

        match self
            .peers
            .send_within(&leader_address, request, response_timeout)
            .await?
        {
            ResponsePayload::ReplicaFetch(ReplicaFetchResponse::Records {
                records,
                high_watermark,
            }) => {
                self.replica
                    .append_replicated(position.leader_epoch, &records, high_watermark)?;
            }
            ResponsePayload::ReplicaFetch(ReplicaFetchResponse::Diverged(leader_log)) => {
                self.logger.warn(&format!(
                    "Replica {} diverged from its leader and is truncated",
                    self.replica.partition()
                ));
                self.replica
                    .truncate_to_leader_log(position.leader_epoch, leader_log)?;
            }
            ResponsePayload::Error(error) => return Err(error.into()),
            unexpected => {
                return Err(BrokerError::new(
                    ErrorCode::Internal,
                    format!("Leader answered a replica fetch with {unexpected:?}"),
                ));
            }
        }
        Ok(())
    }
}
