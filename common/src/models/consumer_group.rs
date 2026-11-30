use serde::{Deserialize, Serialize};

use crate::models::identifiers::{ConsumerId, GroupGeneration};
use crate::models::partition::TopicPartition;

/// What one consumer currently owns in its group; a new generation means the group was rebalanced.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupMembership {
    pub generation: GroupGeneration,
    pub assigned_partitions: Vec<TopicPartition>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupMemberGeneration {
    pub member_id: ConsumerId,
    pub generation: GroupGeneration,
}
