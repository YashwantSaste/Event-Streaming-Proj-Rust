//! The cluster as the HTTP API presents it, derived from one observation.

use common::models::cluster::{BrokerAddress, PartitionMetadata};
use common::models::identifiers::{
    BrokerId, ConsumerGroupId, ConsumerId, GroupGeneration, LeaderEpoch, Offset, PartitionId,
    Timestamp, TopicName,
};
use common::models::partition::TopicPartition;
use common::models::topic::TopicConfiguration;
use common::protocol::controller::GroupDescription;
use common::protocol::operations::TrafficCounters;
use serde::Serialize;

use crate::cluster_monitor::ClusterObservation;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum HealthStatus {
    Healthy,
    /// Serving, but with less redundancy or capacity than configured.
    Degraded,
    /// Some data cannot be read or written, or nothing can be changed.
    Unavailable,
}

#[derive(Debug, Serialize)]
pub struct HealthView {
    pub status: HealthStatus,
    pub controller_id: Option<BrokerId>,
    pub brokers_alive: usize,
    pub brokers_total: usize,
    pub topics: usize,
    pub partitions: usize,
    pub offline_partitions: usize,
    pub under_replicated_partitions: usize,
    /// Partitions with a leader but fewer in-sync replicas than the topic's
    /// `min_in_sync_replicas`: they refuse writes that must be acknowledged by all of them.
    pub partitions_below_min_in_sync: usize,
    /// What is wrong, in words an operator can act on.
    pub issues: Vec<String>,
}

impl HealthView {
    pub fn of(observation: &ClusterObservation) -> Self {
        let brokers_total = observation.cluster.brokers.len();
        let brokers_alive = observation.cluster.alive_broker_ids().len();
        let partitions: Vec<&PartitionMetadata> = observation
            .partitions()
            .map(|(_, partition)| partition)
            .collect();
        let offline_partitions = partitions.iter().filter(|p| p.leader.is_none()).count();
        let under_replicated_partitions = partitions
            .iter()
            .filter(|partition| PartitionView::is_under_replicated(partition))
            .count();
        let partitions_below_min_in_sync = Self::partitions_below_min_in_sync(observation);

        let mut issues = Vec::new();
        if observation.controller_id.is_none() {
            issues.push("No active controller: topics, groups and leaders cannot change".into());
        }
        if offline_partitions > 0 {
            issues.push(format!(
                "{offline_partitions} partition(s) have no leader and cannot be read or written"
            ));
        }
        if partitions_below_min_in_sync > 0 {
            issues.push(format!(
                "{partitions_below_min_in_sync} partition(s) have fewer in-sync replicas than \
                 their topic's min_in_sync_replicas and refuse writes acknowledged by all replicas"
            ));
        }
        if brokers_alive < brokers_total {
            issues.push(format!(
                "{} of {brokers_total} broker(s) are down",
                brokers_total - brokers_alive
            ));
        }
        if under_replicated_partitions > 0 {
            issues.push(format!(
                "{under_replicated_partitions} partition(s) have fewer in-sync replicas than replicas"
            ));
        }

        let cannot_serve = observation.controller_id.is_none()
            || offline_partitions > 0
            || partitions_below_min_in_sync > 0;
        let status = match (cannot_serve, issues.is_empty()) {
            (true, _) => HealthStatus::Unavailable,
            (false, false) => HealthStatus::Degraded,
            (false, true) => HealthStatus::Healthy,
        };
        Self {
            status,
            controller_id: observation.controller_id,
            brokers_alive,
            brokers_total,
            topics: observation.cluster.topics.len(),
            partitions: partitions.len(),
            offline_partitions,
            under_replicated_partitions,
            partitions_below_min_in_sync,
            issues,
        }
    }

    fn partitions_below_min_in_sync(observation: &ClusterObservation) -> usize {
        let topics = observation.cluster.topics.values();
        topics
            .flat_map(|topic| {
                let min_in_sync_replicas = topic.configuration.min_in_sync_replicas as usize;
                topic.partitions.iter().filter(move |partition| {
                    partition.leader.is_some()
                        && partition.in_sync_replicas.len() < min_in_sync_replicas
                })
            })
            .count()
    }
}

#[derive(Debug, Serialize)]
pub struct BrokerView {
    pub id: BrokerId,
    pub address: BrokerAddress,
    pub is_alive: bool,
    pub is_controller: bool,
    /// Absent when the broker is down or did not answer.
    pub status: Option<BrokerStatusView>,
}

#[derive(Debug, Serialize)]
pub struct BrokerStatusView {
    pub started_at: Timestamp,
    pub metadata_is_current: bool,
    pub hosted_partitions: usize,
    pub led_partitions: usize,
    pub stored_bytes: u64,
    pub traffic: TrafficCounters,
}

impl BrokerView {
    pub fn all(observation: &ClusterObservation) -> Vec<Self> {
        observation
            .cluster
            .brokers
            .iter()
            .map(|(broker_id, broker)| Self {
                id: *broker_id,
                address: broker.address.clone(),
                is_alive: broker.is_alive,
                is_controller: observation.controller_id == Some(*broker_id),
                status: observation
                    .broker_statuses
                    .get(broker_id)
                    .map(|status| BrokerStatusView {
                        started_at: status.started_at,
                        metadata_is_current: status.metadata_is_current,
                        hosted_partitions: status.partitions.len(),
                        led_partitions: status.partitions.iter().filter(|p| p.is_leader).count(),
                        stored_bytes: status.partitions.iter().map(|p| p.size_bytes).sum(),
                        traffic: status.traffic,
                    }),
            })
            .collect()
    }
}

#[derive(Debug, Serialize)]
pub struct TopicView {
    pub name: TopicName,
    #[serde(flatten)]
    pub configuration: TopicConfiguration,
    pub partitions: Vec<PartitionView>,
}

#[derive(Debug, Serialize)]
pub struct PartitionView {
    pub id: PartitionId,
    pub leader: Option<BrokerId>,
    pub leader_epoch: LeaderEpoch,
    pub replicas: Vec<BrokerId>,
    pub in_sync_replicas: Vec<BrokerId>,
    pub is_under_replicated: bool,
    /// The offsets and size come from the leader and are absent while there is none.
    pub log_end_offset: Option<Offset>,
    pub high_watermark: Option<Offset>,
    pub size_bytes: Option<u64>,
}

impl PartitionView {
    fn is_under_replicated(partition: &PartitionMetadata) -> bool {
        partition.in_sync_replicas.len() < partition.replicas.len()
    }

    fn of(
        observation: &ClusterObservation,
        partition: &TopicPartition,
        metadata: &PartitionMetadata,
    ) -> Self {
        let leader_status = observation.leader_status(partition);
        Self {
            id: partition.partition_id,
            leader: metadata.leader,
            leader_epoch: metadata.leader_epoch,
            replicas: metadata.replicas.clone(),
            in_sync_replicas: metadata.in_sync_replicas.clone(),
            is_under_replicated: Self::is_under_replicated(metadata),
            log_end_offset: leader_status.map(|status| status.log_end_offset),
            high_watermark: leader_status.map(|status| status.high_watermark),
            size_bytes: leader_status.map(|status| status.size_bytes),
        }
    }
}

impl TopicView {
    pub fn all(observation: &ClusterObservation) -> Vec<Self> {
        observation
            .cluster
            .topics
            .keys()
            .filter_map(|topic| Self::of(observation, topic))
            .collect()
    }

    pub fn of(observation: &ClusterObservation, topic: &TopicName) -> Option<Self> {
        let metadata = observation.cluster.topics.get(topic)?;
        let partitions = (0_u32..)
            .zip(&metadata.partitions)
            .map(|(partition_id, partition_metadata)| {
                let partition = TopicPartition::new(topic.clone(), PartitionId::new(partition_id));
                PartitionView::of(observation, &partition, partition_metadata)
            })
            .collect();
        Some(Self {
            name: topic.clone(),
            configuration: metadata.configuration.clone(),
            partitions,
        })
    }
}

#[derive(Debug, Serialize)]
pub struct GroupView {
    pub group_id: ConsumerGroupId,
    pub generation: GroupGeneration,
    pub members: Vec<GroupMemberView>,
    pub partitions: Vec<GroupPartitionView>,
    /// Records the group has not consumed yet, over all partitions whose end is known.
    pub total_lag: u64,
}

#[derive(Debug, Serialize)]
pub struct GroupMemberView {
    pub member_id: ConsumerId,
    pub topics: Vec<TopicName>,
    pub assigned_partitions: Vec<PartitionReference>,
}

#[derive(Debug, Serialize)]
pub struct PartitionReference {
    pub topic: TopicName,
    pub partition: PartitionId,
}

impl From<&TopicPartition> for PartitionReference {
    fn from(partition: &TopicPartition) -> Self {
        Self {
            topic: partition.topic.clone(),
            partition: partition.partition_id,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct GroupPartitionView {
    pub topic: TopicName,
    pub partition: PartitionId,
    pub committed_offset: Offset,
    pub high_watermark: Option<Offset>,
    pub lag: Option<u64>,
}

impl GroupView {
    pub fn all(observation: &ClusterObservation) -> Vec<Self> {
        observation
            .groups
            .iter()
            .map(|group| Self::of(observation, group))
            .collect()
    }

    fn of(observation: &ClusterObservation, group: &GroupDescription) -> Self {
        let partitions: Vec<GroupPartitionView> = group
            .committed_offsets
            .iter()
            .map(|committed| {
                let high_watermark = observation
                    .leader_status(&committed.partition)
                    .map(|status| status.high_watermark);
                GroupPartitionView {
                    topic: committed.partition.topic.clone(),
                    partition: committed.partition.partition_id,
                    committed_offset: committed.offset,
                    high_watermark,
                    lag: high_watermark
                        .map(|end| end.value().saturating_sub(committed.offset.value())),
                }
            })
            .collect();

        Self {
            group_id: group.group_id.clone(),
            generation: group.generation,
            members: group
                .members
                .iter()
                .map(|member| GroupMemberView {
                    member_id: member.member_id.clone(),
                    topics: member.topics.clone(),
                    assigned_partitions: member
                        .assigned_partitions
                        .iter()
                        .map(Into::into)
                        .collect(),
                })
                .collect(),
            total_lag: partitions
                .iter()
                .filter_map(|partition| partition.lag)
                .sum(),
            partitions,
        }
    }
}
