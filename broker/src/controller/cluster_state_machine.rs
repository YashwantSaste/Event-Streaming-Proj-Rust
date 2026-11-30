use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use common::error::storage_error::StorageError;
use common::models::cluster::{
    BrokerAddress, BrokerMetadata, ClusterMetadata, PartitionMetadata, TopicMetadata,
};
use common::models::consumer_group::GroupMembership;
use common::models::identifiers::{BrokerId, ConsumerGroupId, LeaderEpoch, TopicName};
use common::models::partition::PartitionOffset;
use common::models::topic::{TopicConfiguration, TopicSettings};
use common::protocol::consensus::{ReplicatedCommand, StateSnapshot};
use common::protocol::controller::{
    BrokerRegistration, CommitOffsetsRequest, ControllerResponse, FetchCommittedOffsetsRequest,
    GroupDescription, GroupMember, InSyncReplicasChange, JoinGroupRequest,
};
use common::protocol::error_code::ErrorCode;
use common::serialization::CompactBinary;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use crate::consensus::replicated_state_machine::ReplicatedStateMachine;
use crate::controller::consumer_group::{ConsumerGroup, MemberSubscription};
use crate::controller::metadata_command::MetadataCommand;
use crate::controller::partition_assignor::{PartitionAssignor, RoundRobinAssignor};
use crate::controller::partition_leadership::PartitionLeadership;
use crate::error::BrokerError;

#[derive(Default, Serialize, Deserialize)]
struct ClusterState {
    cluster: Arc<ClusterMetadata>,
    consumer_groups: BTreeMap<ConsumerGroupId, ConsumerGroup>,
}

/// The cluster metadata as built from the commands the controller quorum committed.
///
/// Every broker runs one and reaches the same state, and each publishes the brokers, topics
/// and partition leaders it knows so the rest of the broker can react to changes.
pub struct ClusterStateMachine {
    state: ClusterState,
    published_cluster: watch::Sender<Arc<ClusterMetadata>>,
    assignor: Box<dyn PartitionAssignor>,
}

impl ClusterStateMachine {
    pub fn new(published_cluster: watch::Sender<Arc<ClusterMetadata>>) -> Self {
        Self {
            state: ClusterState::default(),
            published_cluster,
            assignor: Box::new(RoundRobinAssignor),
        }
    }

    pub fn cluster(&self) -> &ClusterMetadata {
        &self.state.cluster
    }

    pub fn is_registered(&self, registration: &BrokerRegistration) -> bool {
        self.state
            .cluster
            .brokers
            .get(&registration.broker_id)
            .is_some_and(|broker| broker.is_alive && broker.address == registration.address)
    }

    pub fn group_membership(&self, member: &GroupMember) -> Result<GroupMembership, BrokerError> {
        self.state
            .consumer_groups
            .get(&member.group_id)
            .ok_or_else(|| {
                BrokerError::new(
                    ErrorCode::UnknownGroupMember,
                    format!("Consumer group '{}' has no members", member.group_id),
                )
            })?
            .membership_of(&member.member_id)
    }

    pub fn committed_offsets(
        &self,
        request: &FetchCommittedOffsetsRequest,
    ) -> Vec<PartitionOffset> {
        self.state
            .consumer_groups
            .get(&request.group_id)
            .map(|group| group.committed_offsets(&request.partitions))
            .unwrap_or_default()
    }

    pub fn group_member_sessions(&self) -> Vec<(GroupMember, Duration)> {
        let mut sessions = Vec::new();
        for (group_id, group) in &self.state.consumer_groups {
            for (member_id, session_timeout) in group.session_timeouts() {
                let member = GroupMember {
                    group_id: group_id.clone(),
                    member_id: member_id.clone(),
                };
                sessions.push((member, session_timeout));
            }
        }
        sessions
    }

    fn execute(&mut self, command: MetadataCommand) -> Result<ControllerResponse, BrokerError> {
        match command {
            MetadataCommand::RegisterBroker(registration) => self.register_broker(registration),
            MetadataCommand::FenceBroker(broker_id) => self.fence_broker(broker_id),
            MetadataCommand::CreateTopic {
                topic,
                configuration,
            } => return self.create_topic(topic, configuration),
            MetadataCommand::AlterTopic { topic, settings } => {
                self.alter_topic(&topic, &settings)?
            }
            MetadataCommand::AlterInSyncReplicas(change) => self.alter_in_sync_replicas(change)?,
            MetadataCommand::JoinGroup(request) => return Ok(self.join_group(request)),
            MetadataCommand::LeaveGroup(member) => self.leave_group(&member),
            MetadataCommand::CommitOffsets(request) => self.commit_offsets(request)?,
        }
        Ok(ControllerResponse::Acknowledged)
    }

    fn register_broker(&mut self, registration: BrokerRegistration) {
        if self.is_registered(&registration) {
            return;
        }
        let cluster = self.changing_cluster();
        cluster.brokers.insert(
            registration.broker_id,
            BrokerMetadata {
                address: registration.address,
                is_alive: true,
            },
        );
        for topic in cluster.topics.values_mut() {
            let unclean_election_allowed = topic.configuration.unclean_leader_election;
            for partition in &mut topic.partitions {
                PartitionLeadership::restore_replica(
                    partition,
                    registration.broker_id,
                    unclean_election_allowed,
                );
            }
        }
    }

    fn fence_broker(&mut self, broker_id: BrokerId) {
        if !self.state.cluster.is_broker_alive(broker_id) {
            return;
        }
        let cluster = self.changing_cluster();
        if let Some(broker) = cluster.brokers.get_mut(&broker_id) {
            broker.is_alive = false;
        }
        let alive_brokers: BTreeSet<BrokerId> = cluster.alive_broker_ids().into_iter().collect();
        for topic in cluster.topics.values_mut() {
            let unclean_election_allowed = topic.configuration.unclean_leader_election;
            for partition in &mut topic.partitions {
                PartitionLeadership::remove_failed_replica(
                    partition,
                    broker_id,
                    &alive_brokers,
                    unclean_election_allowed,
                );
            }
        }
    }

    fn create_topic(
        &mut self,
        topic: TopicName,
        configuration: TopicConfiguration,
    ) -> Result<ControllerResponse, BrokerError> {
        if self.state.cluster.topics.contains_key(&topic) {
            return Err(BrokerError::new(
                ErrorCode::TopicAlreadyExists,
                format!("Topic '{topic}' already exists"),
            ));
        }
        let alive_brokers = self.state.cluster.alive_broker_ids();
        let replication_factor = configuration.replication_factor as usize;
        if replication_factor > alive_brokers.len() {
            return Err(BrokerError::new(
                ErrorCode::InvalidReplicationFactor,
                format!(
                    "Replication factor {replication_factor} needs as many live brokers, but only {} are alive",
                    alive_brokers.len()
                ),
            ));
        }

        // Shifting the first replica per partition and per topic spreads leaders over the brokers.
        let first_replica_shift = self.state.cluster.topics.len();
        let partitions = (0..configuration.partition_count as usize)
            .map(|partition_index| {
                let replicas: Vec<BrokerId> = (0..replication_factor)
                    .map(|replica_index| {
                        let position = first_replica_shift + partition_index + replica_index;
                        alive_brokers[position % alive_brokers.len()]
                    })
                    .collect();
                PartitionMetadata {
                    leader: replicas.first().copied(),
                    in_sync_replicas: replicas.clone(),
                    in_sync_replicas_version: 0,
                    replicas,
                    leader_epoch: LeaderEpoch::default(),
                }
            })
            .collect();

        let topic_metadata = TopicMetadata {
            configuration,
            partitions,
        };
        self.changing_cluster()
            .topics
            .insert(topic.clone(), topic_metadata);
        self.rebalance_groups_subscribed_to(&topic);
        Ok(ControllerResponse::TopicCreated(topic))
    }

    /// Partition count and replication factor describe where the data lives and stay fixed;
    /// everything else takes effect while the topic is in use.
    fn alter_topic(
        &mut self,
        topic: &TopicName,
        settings: &TopicSettings,
    ) -> Result<(), BrokerError> {
        let current = self.state.cluster.topics.get(topic).ok_or_else(|| {
            BrokerError::new(
                ErrorCode::UnknownTopicOrPartition,
                format!("Topic '{topic}' does not exist"),
            )
        })?;
        let moves_data =
            settings.partition_count.is_some() || settings.replication_factor.is_some();
        if moves_data {
            return Err(BrokerError::new(
                ErrorCode::InvalidRequest,
                "The partition count and replication factor of a topic cannot be changed",
            ));
        }

        let altered = settings.or_defaults(&current.configuration).validated()?;
        if let Some(topic) = self.changing_cluster().topics.get_mut(topic) {
            topic.configuration = altered;
        }
        Ok(())
    }

    pub fn describe_groups(&self) -> Vec<GroupDescription> {
        self.state
            .consumer_groups
            .iter()
            .map(|(group_id, group)| group.describe(group_id))
            .collect()
    }

    fn alter_in_sync_replicas(&mut self, change: InSyncReplicasChange) -> Result<(), BrokerError> {
        let partition = self
            .state
            .cluster
            .partition(&change.partition)
            .ok_or_else(|| {
                BrokerError::new(
                    ErrorCode::UnknownTopicOrPartition,
                    format!("Partition {} does not exist", change.partition),
                )
            })?;

        let is_from_current_leader =
            partition.leader.is_some() && partition.leader_epoch == change.leader_epoch;
        let is_based_on_latest_decision =
            partition.in_sync_replicas_version == change.expected_version;
        if !is_from_current_leader || !is_based_on_latest_decision {
            return Err(BrokerError::new(
                ErrorCode::FencedLeaderEpoch,
                format!(
                    "Partition {} moved on from leader epoch {} and in-sync version {}",
                    change.partition, change.leader_epoch, change.expected_version
                ),
            ));
        }
        let keeps_leader_in_sync = partition
            .leader
            .is_some_and(|leader| change.in_sync_replicas.contains(&leader));
        let lists_only_replicas = change
            .in_sync_replicas
            .iter()
            .all(|replica| partition.replicas.contains(replica));
        if !keeps_leader_in_sync || !lists_only_replicas {
            return Err(BrokerError::new(
                ErrorCode::InvalidRequest,
                format!(
                    "In-sync replicas of {} must be replicas and include the leader",
                    change.partition
                ),
            ));
        }

        if let Some(partition) = self.changing_cluster().partition_mut(&change.partition) {
            PartitionLeadership::decide_in_sync_replicas(partition, change.in_sync_replicas);
        }
        Ok(())
    }

    fn join_group(&mut self, request: JoinGroupRequest) -> ControllerResponse {
        let subscription = MemberSubscription {
            topics: request.topics,
            session_timeout_ms: request.session_timeout_ms,
        };
        let group = self
            .state
            .consumer_groups
            .entry(request.member.group_id)
            .or_default();
        group.join(
            request.member.member_id.clone(),
            subscription,
            &self.state.cluster,
            self.assignor.as_ref(),
        );
        let membership = group.membership_of(&request.member.member_id);
        ControllerResponse::GroupMembership(membership.unwrap_or_default())
    }

    fn leave_group(&mut self, member: &GroupMember) {
        if let Some(group) = self.state.consumer_groups.get_mut(&member.group_id) {
            group.leave(
                &member.member_id,
                &self.state.cluster,
                self.assignor.as_ref(),
            );
        }
    }

    fn commit_offsets(&mut self, request: CommitOffsetsRequest) -> Result<(), BrokerError> {
        let committed_by_member = request.committed_by.is_some();
        let group_exists = self.state.consumer_groups.contains_key(&request.group_id);
        if committed_by_member && !group_exists {
            return Err(BrokerError::new(
                ErrorCode::UnknownGroupMember,
                format!("Consumer group '{}' has no members", request.group_id),
            ));
        }
        self.state
            .consumer_groups
            .entry(request.group_id)
            .or_default()
            .commit(request.committed_by.as_ref(), request.offsets)
    }

    fn rebalance_groups_subscribed_to(&mut self, topic: &TopicName) {
        for group in self.state.consumer_groups.values_mut() {
            if group.is_subscribed_to(topic) {
                group.rebalance(&self.state.cluster, self.assignor.as_ref());
            }
        }
    }

    /// Hands out the metadata for modification and marks it as a new version to publish.
    fn changing_cluster(&mut self) -> &mut ClusterMetadata {
        let cluster = Arc::make_mut(&mut self.state.cluster);
        cluster.version += 1;
        cluster
    }

    fn publish_cluster(&self) {
        self.published_cluster.send_if_modified(|published| {
            let changed = !Arc::ptr_eq(published, &self.state.cluster);
            if changed {
                *published = Arc::clone(&self.state.cluster);
            }
            changed
        });
    }
}

impl ReplicatedStateMachine for ClusterStateMachine {
    type Outcome = Result<ControllerResponse, BrokerError>;

    fn apply(&mut self, command: &ReplicatedCommand) -> Self::Outcome {
        let version_before = self.state.cluster.version;
        let outcome =
            MetadataCommand::from_replicated(command).and_then(|command| self.execute(command));
        if self.state.cluster.version != version_before {
            self.publish_cluster();
        }
        outcome
    }

    fn snapshot(&self) -> Result<StateSnapshot, StorageError> {
        Ok(StateSnapshot::new(CompactBinary::encode(&self.state)?))
    }

    fn restore(&mut self, snapshot: &StateSnapshot) -> Result<(), StorageError> {
        self.state = CompactBinary::decode(snapshot.bytes())?;
        self.publish_cluster();
        Ok(())
    }

    fn observers(&self) -> Vec<(BrokerId, BrokerAddress)> {
        self.state
            .cluster
            .brokers
            .iter()
            .filter(|(_, broker)| broker.is_alive)
            .map(|(broker_id, broker)| (*broker_id, broker.address.clone()))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use common::models::partition::TopicPartition;
    use common::models::topic::TopicSettings;

    use super::*;

    const REPLICATED_TWICE: u32 = 2;

    fn state_machine() -> ClusterStateMachine {
        let (published_cluster, _) = watch::channel(Arc::new(ClusterMetadata::default()));
        ClusterStateMachine::new(published_cluster)
    }

    fn apply(
        state_machine: &mut ClusterStateMachine,
        command: MetadataCommand,
    ) -> Result<ControllerResponse, BrokerError> {
        state_machine.apply(&command.to_replicated().unwrap())
    }

    fn register_brokers(state_machine: &mut ClusterStateMachine, broker_ids: &[u32]) {
        for broker_id in broker_ids {
            let registration = BrokerRegistration {
                broker_id: BrokerId::new(*broker_id),
                address: BrokerAddress::new("127.0.0.1", 9000 + *broker_id as u16),
            };
            apply(state_machine, MetadataCommand::RegisterBroker(registration)).unwrap();
        }
    }

    fn create_topic(
        state_machine: &mut ClusterStateMachine,
        name: &str,
        replication_factor: u32,
    ) -> Result<ControllerResponse, BrokerError> {
        let defaults = TopicConfiguration {
            partition_count: 3,
            replication_factor,
            min_in_sync_replicas: 1,
            unclean_leader_election: false,
            segment_max_bytes: 1024,
        };
        let command = MetadataCommand::CreateTopic {
            topic: name.parse().unwrap(),
            configuration: TopicSettings::default().or_defaults(&defaults),
        };
        apply(state_machine, command)
    }

    fn first_partition(state_machine: &ClusterStateMachine, topic: &str) -> PartitionMetadata {
        let partition = TopicPartition::new(topic.parse().unwrap(), Default::default());
        state_machine
            .cluster()
            .partition(&partition)
            .unwrap()
            .clone()
    }

    #[test]
    fn a_topic_needs_as_many_live_brokers_as_its_replication_factor() {
        let mut state_machine = state_machine();
        register_brokers(&mut state_machine, &[1]);

        let too_few_brokers = create_topic(&mut state_machine, "orders", REPLICATED_TWICE);
        register_brokers(&mut state_machine, &[2]);
        let enough_brokers = create_topic(&mut state_machine, "orders", REPLICATED_TWICE);

        assert_eq!(
            too_few_brokers.unwrap_err().code(),
            ErrorCode::InvalidReplicationFactor
        );
        assert!(enough_brokers.is_ok());
    }

    #[test]
    fn partition_leaders_are_spread_over_the_brokers() {
        let mut state_machine = state_machine();
        register_brokers(&mut state_machine, &[1, 2, 3]);

        create_topic(&mut state_machine, "orders", REPLICATED_TWICE).unwrap();

        let orders = &state_machine.cluster().topics[&"orders".parse().unwrap()];
        let leaders: Vec<u32> = orders
            .partitions
            .iter()
            .filter_map(|partition| Some(partition.leader?.value()))
            .collect();
        assert_eq!(leaders, [1, 2, 3]);
    }

    #[test]
    fn an_in_sync_change_based_on_an_outdated_decision_is_refused() {
        let mut state_machine = state_machine();
        register_brokers(&mut state_machine, &[1, 2]);
        create_topic(&mut state_machine, "orders", REPLICATED_TWICE).unwrap();
        let created = first_partition(&state_machine, "orders");
        let shrinking = InSyncReplicasChange {
            partition: TopicPartition::new("orders".parse().unwrap(), Default::default()),
            leader_epoch: created.leader_epoch,
            expected_version: created.in_sync_replicas_version,
            in_sync_replicas: created.leader.into_iter().collect(),
        };

        let first_attempt = apply(
            &mut state_machine,
            MetadataCommand::AlterInSyncReplicas(shrinking.clone()),
        );
        let delayed_duplicate = apply(
            &mut state_machine,
            MetadataCommand::AlterInSyncReplicas(shrinking.clone()),
        );

        assert!(first_attempt.is_ok());
        assert_eq!(
            delayed_duplicate.unwrap_err().code(),
            ErrorCode::FencedLeaderEpoch
        );
        let decided = first_partition(&state_machine, "orders");
        assert_eq!(decided.in_sync_replicas, shrinking.in_sync_replicas);
        assert_eq!(
            decided.in_sync_replicas_version,
            created.in_sync_replicas_version + 1
        );
    }

    #[test]
    fn a_fenced_broker_loses_its_leaderships_until_it_registers_again() {
        let mut state_machine = state_machine();
        register_brokers(&mut state_machine, &[1, 2]);
        create_topic(&mut state_machine, "orders", REPLICATED_TWICE).unwrap();
        let created = first_partition(&state_machine, "orders");
        let failed_leader = created.leader.unwrap();

        apply(
            &mut state_machine,
            MetadataCommand::FenceBroker(failed_leader),
        )
        .unwrap();

        let failed_over = first_partition(&state_machine, "orders");
        assert!(!state_machine.cluster().is_broker_alive(failed_leader));
        assert!(
            failed_over
                .leader
                .is_some_and(|leader| leader != failed_leader)
        );
        assert_eq!(failed_over.leader_epoch, created.leader_epoch.next());
        assert!(!failed_over.in_sync_replicas.contains(&failed_leader));
    }

    #[test]
    fn a_restored_snapshot_reproduces_the_state_it_was_taken_from() {
        let mut original = state_machine();
        register_brokers(&mut original, &[1, 2]);
        create_topic(&mut original, "orders", REPLICATED_TWICE).unwrap();
        let snapshot = original.snapshot().unwrap();

        let mut restored = state_machine();
        restored.restore(&snapshot).unwrap();

        assert_eq!(restored.cluster(), original.cluster());
    }
}
