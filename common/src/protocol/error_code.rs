use std::fmt::{Display, Formatter};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ErrorCode {
    InvalidRequest,
    UnknownTopicOrPartition,
    TopicAlreadyExists,
    InvalidReplicationFactor,
    NotLeaderForPartition,
    NotController,
    /// The broker restarted and has not caught up with the cluster metadata yet.
    BrokerNotReady,
    NotEnoughInSyncReplicas,
    FencedLeaderEpoch,
    OffsetOutOfRange,
    RequestTimedOut,
    UnknownGroupMember,
    StaleGroupGeneration,
    StorageFailure,
    Internal,
}

impl ErrorCode {
    /// True when the same request can succeed later, typically once leadership or metadata has settled.
    pub fn is_retriable(self) -> bool {
        matches!(
            self,
            Self::UnknownTopicOrPartition
                | Self::NotLeaderForPartition
                | Self::NotController
                | Self::BrokerNotReady
                | Self::NotEnoughInSyncReplicas
                | Self::FencedLeaderEpoch
                | Self::RequestTimedOut
        )
    }
}

impl Display for ErrorCode {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{self:?}")
    }
}
