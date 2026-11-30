use std::collections::BTreeMap;
use std::time::Duration;

use common::models::cluster::ClusterMetadata;
use common::models::consumer_group::{GroupMemberGeneration, GroupMembership};
use common::models::identifiers::{
    ConsumerGroupId, ConsumerId, GroupGeneration, Offset, TopicName,
};
use common::models::partition::{PartitionOffset, TopicPartition};
use common::protocol::controller::{GroupDescription, GroupMemberDescription};
use common::protocol::error_code::ErrorCode;
use serde::{Deserialize, Serialize};

use crate::controller::partition_assignor::{Assignments, PartitionAssignor};
use crate::error::BrokerError;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberSubscription {
    pub topics: Vec<TopicName>,
    pub session_timeout_ms: u64,
}

/// The replicated state of one consumer group: who is in it, who reads what, and how far they got.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ConsumerGroup {
    /// Grows with every change of membership or assignment, which invalidates older commits.
    generation: GroupGeneration,
    members: BTreeMap<ConsumerId, MemberSubscription>,
    assignments: Assignments,
    committed_offsets: BTreeMap<TopicPartition, Offset>,
}

impl ConsumerGroup {
    pub fn join(
        &mut self,
        member_id: ConsumerId,
        subscription: MemberSubscription,
        cluster: &ClusterMetadata,
        assignor: &dyn PartitionAssignor,
    ) {
        let is_already_joined = self.members.get(&member_id) == Some(&subscription);
        if !is_already_joined {
            self.members.insert(member_id, subscription);
            self.rebalance(cluster, assignor);
        }
    }

    pub fn leave(
        &mut self,
        member_id: &ConsumerId,
        cluster: &ClusterMetadata,
        assignor: &dyn PartitionAssignor,
    ) {
        if self.members.remove(member_id).is_some() {
            self.rebalance(cluster, assignor);
        }
    }

    pub fn rebalance(&mut self, cluster: &ClusterMetadata, assignor: &dyn PartitionAssignor) {
        let subscriptions = self
            .members
            .iter()
            .map(|(member_id, subscription)| (member_id.clone(), subscription.topics.clone()))
            .collect();
        self.assignments = assignor.assign(&subscriptions, cluster);
        self.generation = self.generation.next();
    }

    pub fn commit(
        &mut self,
        committed_by: Option<&GroupMemberGeneration>,
        offsets: Vec<PartitionOffset>,
    ) -> Result<(), BrokerError> {
        if let Some(committer) = committed_by {
            self.membership_of(&committer.member_id)?;
            if committer.generation != self.generation {
                return Err(BrokerError::new(
                    ErrorCode::StaleGroupGeneration,
                    format!(
                        "The group was rebalanced to generation {} after generation {}",
                        self.generation, committer.generation
                    ),
                ));
            }
        }

        for committed in offsets {
            self.committed_offsets
                .insert(committed.partition, committed.offset);
        }
        Ok(())
    }

    pub fn membership_of(&self, member_id: &ConsumerId) -> Result<GroupMembership, BrokerError> {
        if !self.members.contains_key(member_id) {
            return Err(BrokerError::new(
                ErrorCode::UnknownGroupMember,
                format!("Consumer '{member_id}' is not a member of the group"),
            ));
        }
        Ok(GroupMembership {
            generation: self.generation,
            assigned_partitions: self.assignments.get(member_id).cloned().unwrap_or_default(),
        })
    }

    pub fn committed_offsets(&self, partitions: &[TopicPartition]) -> Vec<PartitionOffset> {
        partitions
            .iter()
            .filter_map(|partition| {
                let offset = self.committed_offsets.get(partition)?;
                Some(PartitionOffset::new(partition.clone(), *offset))
            })
            .collect()
    }

    pub fn describe(&self, group_id: &ConsumerGroupId) -> GroupDescription {
        let members = self
            .members
            .iter()
            .map(|(member_id, subscription)| GroupMemberDescription {
                member_id: member_id.clone(),
                topics: subscription.topics.clone(),
                assigned_partitions: self.assignments.get(member_id).cloned().unwrap_or_default(),
            })
            .collect();
        let committed_offsets = self
            .committed_offsets
            .iter()
            .map(|(partition, offset)| PartitionOffset::new(partition.clone(), *offset))
            .collect();

        GroupDescription {
            group_id: group_id.clone(),
            generation: self.generation,
            members,
            committed_offsets,
        }
    }

    pub fn is_subscribed_to(&self, topic: &TopicName) -> bool {
        self.members
            .values()
            .any(|subscription| subscription.topics.contains(topic))
    }

    pub fn session_timeouts(&self) -> impl Iterator<Item = (&ConsumerId, Duration)> {
        self.members.iter().map(|(member_id, subscription)| {
            let session_timeout = Duration::from_millis(subscription.session_timeout_ms);
            (member_id, session_timeout)
        })
    }
}
