use std::collections::{BTreeMap, BTreeSet};

use common::models::cluster::ClusterMetadata;
use common::models::identifiers::{ConsumerId, PartitionId, TopicName};
use common::models::partition::TopicPartition;

pub type Subscriptions = BTreeMap<ConsumerId, Vec<TopicName>>;
pub type Assignments = BTreeMap<ConsumerId, Vec<TopicPartition>>;

/// Divides the partitions of the subscribed topics among the members of a consumer group.
///
/// The assignment is computed while applying a replicated command, so an implementation must
/// return the same result on every broker for the same input.
pub trait PartitionAssignor: Send + Sync {
    fn assign(&self, subscriptions: &Subscriptions, cluster: &ClusterMetadata) -> Assignments;
}

/// Hands out partitions one by one to the members subscribed to their topic.
pub struct RoundRobinAssignor;

impl PartitionAssignor for RoundRobinAssignor {
    fn assign(&self, subscriptions: &Subscriptions, cluster: &ClusterMetadata) -> Assignments {
        let mut assignments: Assignments = subscriptions
            .keys()
            .map(|member| (member.clone(), Vec::new()))
            .collect();
        let subscribed_topics: BTreeSet<&TopicName> = subscriptions.values().flatten().collect();
        let mut assigned_partitions = 0;

        for topic in subscribed_topics {
            let subscribers: Vec<&ConsumerId> = subscriptions
                .iter()
                .filter(|(_, topics)| topics.contains(topic))
                .map(|(member, _)| member)
                .collect();

            for partition_id in 0..cluster.partition_count(topic) {
                let owner = subscribers[assigned_partitions % subscribers.len()];
                if let Some(owned_partitions) = assignments.get_mut(owner) {
                    let partition_id = PartitionId::new(partition_id);
                    owned_partitions.push(TopicPartition::new(topic.clone(), partition_id));
                }
                assigned_partitions += 1;
            }
        }
        assignments
    }
}
