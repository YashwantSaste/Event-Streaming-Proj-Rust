use std::fmt::{Display, Formatter};

use serde::{Deserialize, Serialize};

use crate::models::identifiers::{Offset, PartitionId, TopicName};

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TopicPartition {
    pub topic: TopicName,
    pub partition_id: PartitionId,
}

impl TopicPartition {
    pub fn new(topic: TopicName, partition_id: PartitionId) -> Self {
        Self {
            topic,
            partition_id,
        }
    }
}

impl Display for TopicPartition {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}-{}", self.topic, self.partition_id)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionOffset {
    pub partition: TopicPartition,
    pub offset: Offset,
}

impl PartitionOffset {
    pub fn new(partition: TopicPartition, offset: Offset) -> Self {
        Self { partition, offset }
    }
}
