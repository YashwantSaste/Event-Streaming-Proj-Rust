use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use client::admin_client::AdminClient;
use client::client_error::ClientError;
use common::models::cluster::{ClusterMetadata, PartitionMetadata};
use common::models::identifiers::{BrokerId, PartitionId, Timestamp};
use common::models::partition::TopicPartition;
use common::protocol::controller::GroupDescription;
use common::protocol::operations::{BrokerStatus, PartitionStatus};
use common::sync::PoisonTolerantMutex;
use tokio::task::JoinSet;

/// Everything the cluster reported about itself at one moment.
pub struct ClusterObservation {
    pub observed_at: Timestamp,
    pub controller_id: Option<BrokerId>,
    pub cluster: Arc<ClusterMetadata>,
    /// Only brokers that answered are present; a live broker missing here is unreachable.
    pub broker_statuses: BTreeMap<BrokerId, BrokerStatus>,
    pub groups: Vec<GroupDescription>,
}

impl ClusterObservation {
    pub fn partitions(&self) -> impl Iterator<Item = (TopicPartition, &PartitionMetadata)> {
        self.cluster.topics.iter().flat_map(|(topic, metadata)| {
            (0_u32..)
                .zip(&metadata.partitions)
                .map(move |(partition_id, partition)| {
                    let partition_id = PartitionId::new(partition_id);
                    (TopicPartition::new(topic.clone(), partition_id), partition)
                })
        })
    }

    /// What the partition's leader reported: its offsets and size are the authoritative ones.
    pub fn leader_status(&self, partition: &TopicPartition) -> Option<&PartitionStatus> {
        let leader = self.cluster.partition(partition)?.leader?;
        self.broker_statuses
            .get(&leader)?
            .partitions
            .iter()
            .find(|status| status.partition == *partition)
    }
}

struct RecentObservation {
    taken_at: Instant,
    observation: Arc<ClusterObservation>,
}

/// Collects the state of the cluster from its brokers, and reuses a very recent collection
/// so that a page showing several views of the cluster asks the brokers once.
pub struct ClusterMonitor {
    admin: Arc<AdminClient>,
    observation_max_age: Duration,
    most_recent: Mutex<Option<RecentObservation>>,
}

impl ClusterMonitor {
    pub fn new(admin: Arc<AdminClient>, observation_max_age: Duration) -> Self {
        Self {
            admin,
            observation_max_age,
            most_recent: Mutex::new(None),
        }
    }

    pub async fn observation(&self) -> Result<Arc<ClusterObservation>, ClientError> {
        let still_fresh = self
            .most_recent
            .acquire()
            .as_ref()
            .filter(|recent| recent.taken_at.elapsed() <= self.observation_max_age)
            .map(|recent| Arc::clone(&recent.observation));
        match still_fresh {
            Some(observation) => Ok(observation),
            None => self.observe_now().await,
        }
    }

    /// Makes the next reader see the effect of a change that was just made through the gateway.
    pub fn discard_recent_observation(&self) {
        self.most_recent.acquire().take();
    }

    pub async fn observe_now(&self) -> Result<Arc<ClusterObservation>, ClientError> {
        let metadata = self.admin.describe_cluster().await?;
        let observation = Arc::new(ClusterObservation {
            observed_at: Timestamp::now(),
            controller_id: metadata.controller_id,
            broker_statuses: self.statuses_of_live_brokers(&metadata.cluster).await,
            // Without a controller the groups are unknown; the rest is still worth showing.
            groups: self.admin.describe_groups().await.unwrap_or_default(),
            cluster: metadata.cluster,
        });

        *self.most_recent.acquire() = Some(RecentObservation {
            taken_at: Instant::now(),
            observation: Arc::clone(&observation),
        });
        Ok(observation)
    }

    async fn statuses_of_live_brokers(
        &self,
        cluster: &ClusterMetadata,
    ) -> BTreeMap<BrokerId, BrokerStatus> {
        let mut asking = JoinSet::new();
        for broker_id in cluster.alive_broker_ids() {
            let admin = Arc::clone(&self.admin);
            asking.spawn(async move { admin.broker_status(broker_id).await });
        }

        let mut statuses = BTreeMap::new();
        while let Some(answer) = asking.join_next().await {
            if let Ok(Ok(status)) = answer {
                statuses.insert(status.broker_id, status);
            }
        }
        statuses
    }
}
