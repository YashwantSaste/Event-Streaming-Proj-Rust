use serde::{Deserialize, Serialize};

use crate::error::application_error::ApplicationError;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicConfiguration {
    pub partition_count: u32,
    pub replication_factor: u32,
    pub min_in_sync_replicas: u32,
    pub unclean_leader_election: bool,
    pub segment_max_bytes: u64,
}

impl TopicConfiguration {
    pub fn validated(self) -> Result<Self, ApplicationError> {
        if self.partition_count == 0 {
            return Err(ApplicationError::new(
                "topic partition_count must be greater than zero",
            ));
        }
        if self.replication_factor == 0 {
            return Err(ApplicationError::new(
                "topic replication_factor must be greater than zero",
            ));
        }
        if self.min_in_sync_replicas == 0 || self.min_in_sync_replicas > self.replication_factor {
            return Err(ApplicationError::new(format!(
                "topic min_in_sync_replicas must be between 1 and the replication factor {}",
                self.replication_factor
            )));
        }
        if self.segment_max_bytes == 0 {
            return Err(ApplicationError::new(
                "topic segment_max_bytes must be greater than zero",
            ));
        }
        Ok(self)
    }
}

/// Per-topic overrides; every unset value falls back to the controller's configured default.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicSettings {
    pub partition_count: Option<u32>,
    pub replication_factor: Option<u32>,
    pub min_in_sync_replicas: Option<u32>,
    pub unclean_leader_election: Option<bool>,
    pub segment_max_bytes: Option<u64>,
}

impl TopicSettings {
    pub fn or_defaults(&self, defaults: &TopicConfiguration) -> TopicConfiguration {
        let replication_factor = self
            .replication_factor
            .unwrap_or(defaults.replication_factor);
        TopicConfiguration {
            partition_count: self.partition_count.unwrap_or(defaults.partition_count),
            replication_factor,
            min_in_sync_replicas: self
                .min_in_sync_replicas
                .unwrap_or(defaults.min_in_sync_replicas.min(replication_factor)),
            unclean_leader_election: self
                .unclean_leader_election
                .unwrap_or(defaults.unclean_leader_election),
            segment_max_bytes: self.segment_max_bytes.unwrap_or(defaults.segment_max_bytes),
        }
    }

    pub fn are_in_effect(&self, configuration: &TopicConfiguration) -> bool {
        self.or_defaults(configuration) == *configuration
    }
}
