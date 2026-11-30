use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use common::error::storage_error::StorageError;
use common::logging::logger::Logger;
use common::models::cluster::ClusterMetadata;
use common::models::identifiers::{BrokerId, PartitionId};
use common::models::partition::TopicPartition;
use common::models::topic::TopicConfiguration;
use common::network::connection_pool::ConnectionPool;
use common::protocol::controller::ControllerRequest;
use common::protocol::error_code::ErrorCode;
use common::sync::{PoisonTolerantMutex, PoisonTolerantRwLock};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::controller::controller_gateway::ControllerGateway;
use crate::error::BrokerError;
use crate::replication::partition_replica::{PartitionReplica, RoleChange};
use crate::replication::replica_fetcher::ReplicaFetcher;
use crate::storage::partition_log::LogSettings;

#[derive(Debug, Clone)]
pub struct ReplicationSettings {
    /// How long a leader holds a follower's fetch when there is nothing new to send.
    pub fetch_max_wait: Duration,
    pub fetch_max_bytes: u32,
    /// A follower that has not caught up for this long is removed from the in-sync replicas.
    pub replica_lag_max: Duration,
    pub in_sync_check_interval: Duration,
    pub retry_backoff: Duration,
}

/// Hosts this broker's partition replicas and keeps their roles aligned with the cluster metadata.
pub struct ReplicaManager {
    broker_id: BrokerId,
    logs_directory: PathBuf,
    log_settings: LogSettings,
    settings: ReplicationSettings,
    cluster: watch::Receiver<Arc<ClusterMetadata>>,
    peers: Arc<ConnectionPool>,
    controller: Arc<ControllerGateway>,
    replicas: RwLock<HashMap<TopicPartition, Arc<PartitionReplica>>>,
    fetchers: Mutex<HashMap<TopicPartition, JoinHandle<()>>>,
    logger: Arc<dyn Logger>,
}

impl ReplicaManager {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        broker_id: BrokerId,
        logs_directory: PathBuf,
        log_settings: LogSettings,
        settings: ReplicationSettings,
        cluster: watch::Receiver<Arc<ClusterMetadata>>,
        peers: Arc<ConnectionPool>,
        controller: Arc<ControllerGateway>,
        logger: Arc<dyn Logger>,
    ) -> Self {
        Self {
            broker_id,
            logs_directory,
            log_settings,
            settings,
            cluster,
            peers,
            controller,
            replicas: RwLock::new(HashMap::new()),
            fetchers: Mutex::new(HashMap::new()),
            logger,
        }
    }

    pub fn hosted_replica(
        &self,
        partition: &TopicPartition,
    ) -> Result<Arc<PartitionReplica>, BrokerError> {
        if let Some(replica) = self.replicas.acquire_read().get(partition) {
            return Ok(Arc::clone(replica));
        }
        let is_known_partition = self.cluster.borrow().partition(partition).is_some();
        Err(if is_known_partition {
            BrokerError::new(
                ErrorCode::NotLeaderForPartition,
                format!("Broker {} does not host {partition}", self.broker_id),
            )
        } else {
            BrokerError::new(
                ErrorCode::UnknownTopicOrPartition,
                format!("Partition {partition} does not exist"),
            )
        })
    }

    /// Applies every metadata change to the hosted replicas.
    ///
    /// It waits for `metadata_is_current` first: acting on metadata from before a restart
    /// could make this broker lead a partition that has since moved to another leader.
    pub async fn run_metadata_synchronization(
        self: Arc<Self>,
        mut metadata_is_current: watch::Receiver<bool>,
    ) {
        if metadata_is_current
            .wait_for(|is_current| *is_current)
            .await
            .is_err()
        {
            return;
        }

        let mut cluster_changes = self.cluster.clone();
        loop {
            let cluster = Arc::clone(&cluster_changes.borrow_and_update());
            self.synchronize_with(&cluster);
            if cluster_changes.changed().await.is_err() {
                return;
            }
        }
    }

    /// Proposes removing lagging followers from, and returning caught-up followers to, the
    /// in-sync replicas of the partitions this broker leads.
    pub async fn run_in_sync_replica_maintenance(self: Arc<Self>) {
        loop {
            tokio::time::sleep(self.settings.in_sync_check_interval).await;

            for replica in self.hosted_replicas() {
                let Some(change) = replica.in_sync_replicas_change(self.settings.replica_lag_max)
                else {
                    continue;
                };
                self.logger.info(&format!(
                    "Proposing in-sync replicas {:?} for {}",
                    change.in_sync_replicas, change.partition
                ));
                let proposal = ControllerRequest::AlterInSyncReplicas(change.clone());
                match self.controller.submit(proposal).await {
                    Ok(_) => replica.note_in_sync_replicas_change_accepted(&change),
                    Err(error) => self
                        .logger
                        .warn(&format!("In-sync replicas were not changed: {error}")),
                }
            }
        }
    }

    pub fn hosted_replicas(&self) -> Vec<Arc<PartitionReplica>> {
        self.replicas.acquire_read().values().cloned().collect()
    }

    pub fn stop_fetching_all(&self) {
        for (_, fetcher) in self.fetchers.acquire().drain() {
            fetcher.abort();
        }
    }

    fn synchronize_with(&self, cluster: &ClusterMetadata) {
        for (topic, topic_metadata) in &cluster.topics {
            for (partition_id, partition_metadata) in (0_u32..).zip(&topic_metadata.partitions) {
                if !partition_metadata.replicas.contains(&self.broker_id) {
                    continue;
                }
                let partition = TopicPartition::new(topic.clone(), PartitionId::new(partition_id));
                let replica = match self.replica_of(&partition, &topic_metadata.configuration) {
                    Ok(replica) => replica,
                    Err(error) => {
                        self.logger
                            .error(&format!("Cannot open replica {partition}: {error}"));
                        continue;
                    }
                };

                let topic_configuration = &topic_metadata.configuration;
                replica.set_segment_max_bytes(topic_configuration.segment_max_bytes);
                let min_in_sync_replicas = topic_configuration.min_in_sync_replicas;
                match replica.apply_metadata(partition_metadata, min_in_sync_replicas) {
                    RoleChange::Unchanged => {}
                    RoleChange::BecameLeader => {
                        self.logger.info(&format!(
                            "Leading {partition} in epoch {}",
                            partition_metadata.leader_epoch
                        ));
                        self.stop_fetching(&partition);
                    }
                    RoleChange::BecameFollower => self.start_fetching(replica),
                }
            }
        }
    }

    fn replica_of(
        &self,
        partition: &TopicPartition,
        topic_configuration: &TopicConfiguration,
    ) -> Result<Arc<PartitionReplica>, StorageError> {
        if let Some(replica) = self.replicas.acquire_read().get(partition) {
            return Ok(Arc::clone(replica));
        }

        let log_settings = LogSettings {
            segment_max_bytes: topic_configuration.segment_max_bytes,
            ..self.log_settings.clone()
        };
        let replica = Arc::new(PartitionReplica::open(
            partition.clone(),
            self.broker_id,
            self.logs_directory.join(partition.to_string()),
            log_settings,
        )?);
        self.replicas
            .acquire_write()
            .insert(partition.clone(), Arc::clone(&replica));
        Ok(replica)
    }

    fn start_fetching(&self, replica: Arc<PartitionReplica>) {
        let partition = replica.partition().clone();
        let fetcher = ReplicaFetcher {
            replica,
            broker_id: self.broker_id,
            cluster: self.cluster.clone(),
            peers: Arc::clone(&self.peers),
            settings: self.settings.clone(),
            logger: Arc::clone(&self.logger),
        };
        let replaced_fetcher = self
            .fetchers
            .acquire()
            .insert(partition, tokio::spawn(fetcher.run()));
        if let Some(replaced_fetcher) = replaced_fetcher {
            replaced_fetcher.abort();
        }
    }

    fn stop_fetching(&self, partition: &TopicPartition) {
        if let Some(fetcher) = self.fetchers.acquire().remove(partition) {
            fetcher.abort();
        }
    }
}
