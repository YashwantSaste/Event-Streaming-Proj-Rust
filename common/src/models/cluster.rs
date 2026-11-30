use std::collections::BTreeMap;
use std::fmt::{Display, Formatter};
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::error::application_error::ApplicationError;
use crate::models::identifiers::{BrokerId, LeaderEpoch, TopicName};
use crate::models::partition::TopicPartition;
use crate::models::topic::TopicConfiguration;

/// A `host:port` endpoint; the host may be a name that is resolved when connecting.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct BrokerAddress(String);

impl BrokerAddress {
    pub fn new(host: &str, port: u16) -> Self {
        Self(format!("{host}:{port}"))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for BrokerAddress {
    type Err = ApplicationError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let invalid = || ApplicationError::new(format!("'{value}' is not a host:port address"));
        let (host, port) = value.trim().rsplit_once(':').ok_or_else(invalid)?;
        if host.is_empty() {
            return Err(invalid());
        }
        let port = port.parse::<u16>().map_err(|_| invalid())?;
        Ok(Self::new(host, port))
    }
}

impl TryFrom<String> for BrokerAddress {
    type Error = ApplicationError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        value.parse()
    }
}

impl From<BrokerAddress> for String {
    fn from(address: BrokerAddress) -> Self {
        address.0
    }
}

impl Display for BrokerAddress {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerMetadata {
    pub address: BrokerAddress,
    pub is_alive: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionMetadata {
    pub replicas: Vec<BrokerId>,
    pub in_sync_replicas: Vec<BrokerId>,
    /// Grows with every decision about the in-sync replicas, so a change proposed against an
    /// earlier decision is recognised and refused.
    pub in_sync_replicas_version: u64,
    pub leader: Option<BrokerId>,
    pub leader_epoch: LeaderEpoch,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicMetadata {
    pub configuration: TopicConfiguration,
    pub partitions: Vec<PartitionMetadata>,
}

/// The replicated view of brokers, topics and partition leadership that every broker and client routes by.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterMetadata {
    pub version: u64,
    pub brokers: BTreeMap<BrokerId, BrokerMetadata>,
    pub topics: BTreeMap<TopicName, TopicMetadata>,
}

impl ClusterMetadata {
    pub fn partition(&self, partition: &TopicPartition) -> Option<&PartitionMetadata> {
        let index = usize::try_from(partition.partition_id.value()).ok()?;
        self.topics.get(&partition.topic)?.partitions.get(index)
    }

    pub fn partition_mut(&mut self, partition: &TopicPartition) -> Option<&mut PartitionMetadata> {
        let index = usize::try_from(partition.partition_id.value()).ok()?;
        self.topics
            .get_mut(&partition.topic)?
            .partitions
            .get_mut(index)
    }

    pub fn partition_count(&self, topic: &TopicName) -> u32 {
        self.topics
            .get(topic)
            .map_or(0, |topic| topic.configuration.partition_count)
    }

    pub fn is_broker_alive(&self, broker_id: BrokerId) -> bool {
        self.brokers
            .get(&broker_id)
            .is_some_and(|broker| broker.is_alive)
    }

    pub fn alive_broker_ids(&self) -> Vec<BrokerId> {
        self.brokers
            .iter()
            .filter(|(_, broker)| broker.is_alive)
            .map(|(broker_id, _)| *broker_id)
            .collect()
    }

    pub fn broker_address(&self, broker_id: BrokerId) -> Option<&BrokerAddress> {
        self.brokers.get(&broker_id).map(|broker| &broker.address)
    }
}
