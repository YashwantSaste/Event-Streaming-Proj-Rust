use common::models::identifiers::{BrokerId, TopicName};
use common::models::topic::{TopicConfiguration, TopicSettings};
use common::protocol::consensus::ReplicatedCommand;
use common::protocol::controller::{
    BrokerRegistration, CommitOffsetsRequest, GroupMember, InSyncReplicasChange, JoinGroupRequest,
};
use common::serialization::CompactBinary;
use serde::{Deserialize, Serialize};

use crate::error::BrokerError;

/// Every change to the cluster metadata, in the form the controller quorum replicates.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MetadataCommand {
    RegisterBroker(BrokerRegistration),
    /// Marks a broker that stopped sending heartbeats as dead and moves its leaderships away.
    FenceBroker(BrokerId),
    CreateTopic {
        topic: TopicName,
        configuration: TopicConfiguration,
    },
    AlterTopic {
        topic: TopicName,
        settings: TopicSettings,
    },
    AlterInSyncReplicas(InSyncReplicasChange),
    JoinGroup(JoinGroupRequest),
    LeaveGroup(GroupMember),
    CommitOffsets(CommitOffsetsRequest),
}

impl MetadataCommand {
    pub fn to_replicated(&self) -> Result<ReplicatedCommand, BrokerError> {
        Ok(ReplicatedCommand::new(CompactBinary::encode(self)?))
    }

    pub fn from_replicated(command: &ReplicatedCommand) -> Result<Self, BrokerError> {
        Ok(CompactBinary::decode(command.bytes())?)
    }
}
