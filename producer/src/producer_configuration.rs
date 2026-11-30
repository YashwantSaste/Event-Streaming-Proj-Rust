use std::time::Duration;

use common::configuration::configuration::Configuration;
use common::error::configuration_error::ConfigurationError;
use common::models::record::Acknowledgement;

use crate::partitioner::PartitionerKind;

/// The `[producer]` section.
#[derive(Debug, Clone)]
pub struct ProducerConfiguration {
    pub acknowledgement: Acknowledgement,
    /// How long the leader may wait for the in-sync replicas before reporting a timeout.
    pub replication_timeout: Duration,
    /// How long a batch waits for more records before it is sent.
    pub linger: Duration,
    pub batch_max_records: usize,
    pub batch_max_bytes: usize,
    pub partitioner: PartitionerKind,
}

impl ProducerConfiguration {
    pub fn from_configuration(configuration: &Configuration) -> Result<Self, ConfigurationError> {
        Ok(Self {
            acknowledgement: configuration
                .parsed_or("producer.acks", Acknowledgement::AllInSyncReplicas)?,
            replication_timeout: configuration
                .milliseconds_or("producer.replication_timeout_ms", 5_000)?,
            linger: configuration.milliseconds_or("producer.linger_ms", 0)?,
            batch_max_records: configuration
                .parsed_or("producer.batch_max_records", 500_usize)?
                .max(1),
            batch_max_bytes: configuration.parsed_or("producer.batch_max_bytes", 1_048_576)?,
            partitioner: configuration
                .parsed_or("producer.partitioner", PartitionerKind::KeyHash)?,
        })
    }
}
