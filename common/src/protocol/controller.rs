use serde::{Deserialize, Serialize};

use crate::models::cluster::BrokerAddress;
use crate::models::consumer_group::{GroupMemberGeneration, GroupMembership};
use crate::models::identifiers::{
    BrokerId, ConsumerGroupId, ConsumerId, GroupGeneration, LeaderEpoch, TopicName,
};
use crate::models::partition::{PartitionOffset, TopicPartition};
use crate::models::topic::TopicSettings;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForwardableControllerRequest {
    pub request: ControllerRequest,
    /// Set by the broker that relays the request, so a relayed request is never relayed again.
    pub forwarded_by: Option<BrokerId>,
}

impl ForwardableControllerRequest {
    pub fn from_origin(request: ControllerRequest) -> Self {
        Self {
            request,
            forwarded_by: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ControllerRequest {
    CreateTopic(TopicSettingsRequest),
    /// Changes the settings of an existing topic that can change while it is in use.
    AlterTopic(TopicSettingsRequest),
    JoinGroup(JoinGroupRequest),
    LeaveGroup(GroupMember),
    GroupHeartbeat(GroupMember),
    CommitOffsets(CommitOffsetsRequest),
    FetchCommittedOffsets(FetchCommittedOffsetsRequest),
    DescribeGroups,
    BrokerHeartbeat(BrokerRegistration),
    AlterInSyncReplicas(InSyncReplicasChange),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ControllerResponse {
    Acknowledged,
    TopicCreated(TopicName),
    GroupMembership(GroupMembership),
    CommittedOffsets(Vec<PartitionOffset>),
    Groups(Vec<GroupDescription>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupDescription {
    pub group_id: ConsumerGroupId,
    pub generation: GroupGeneration,
    pub members: Vec<GroupMemberDescription>,
    pub committed_offsets: Vec<PartitionOffset>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupMemberDescription {
    pub member_id: ConsumerId,
    pub topics: Vec<TopicName>,
    pub assigned_partitions: Vec<TopicPartition>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicSettingsRequest {
    pub topic: TopicName,
    pub settings: TopicSettings,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct GroupMember {
    pub group_id: ConsumerGroupId,
    pub member_id: ConsumerId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinGroupRequest {
    pub member: GroupMember,
    pub topics: Vec<TopicName>,
    pub session_timeout_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitOffsetsRequest {
    pub group_id: ConsumerGroupId,
    /// Present for group members so a commit from a superseded generation is rejected.
    pub committed_by: Option<GroupMemberGeneration>,
    pub offsets: Vec<PartitionOffset>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FetchCommittedOffsetsRequest {
    pub group_id: ConsumerGroupId,
    pub partitions: Vec<TopicPartition>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerRegistration {
    pub broker_id: BrokerId,
    pub address: BrokerAddress,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InSyncReplicasChange {
    pub partition: TopicPartition,
    pub leader_epoch: LeaderEpoch,
    /// The `in_sync_replicas_version` the leader based this change on.
    pub expected_version: u64,
    pub in_sync_replicas: Vec<BrokerId>,
}
