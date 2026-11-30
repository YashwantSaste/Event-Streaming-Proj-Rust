use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::logging::log_level::LogLevel;
use crate::models::cluster::BrokerAddress;
use crate::models::identifiers::{BrokerId, LeaderEpoch, Offset, Timestamp};
use crate::models::partition::TopicPartition;

/// Questions an operator asks one particular broker, as opposed to the cluster as a whole.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum OperationsRequest {
    Status,
    Logs(LogsRequest),
    ReadConfiguration,
    /// Replaces the broker's configuration file; the broker applies it when it next starts.
    WriteConfiguration {
        content: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum OperationsResponse {
    Status(BrokerStatus),
    Logs(Vec<LogLine>),
    Configuration(BrokerConfigurationView),
    ConfigurationWritten,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogsRequest {
    /// Only lines logged after this one are returned, so a viewer can follow the log.
    pub after_sequence: u64,
    pub max_lines: u32,
    pub minimum_level: LogLevel,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogLine {
    pub sequence: u64,
    pub timestamp: Timestamp,
    pub level: LogLevel,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerStatus {
    pub broker_id: BrokerId,
    pub address: BrokerAddress,
    pub started_at: Timestamp,
    pub controller_id: Option<BrokerId>,
    /// False while a restarted broker is still catching up with the cluster metadata.
    pub metadata_is_current: bool,
    pub metadata_version: u64,
    pub traffic: TrafficCounters,
    pub partitions: Vec<PartitionStatus>,
}

/// Totals since the broker started; rates come from comparing two readings.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrafficCounters {
    pub records_produced: u64,
    pub bytes_produced: u64,
    pub records_fetched: u64,
    pub bytes_fetched: u64,
    pub requests_handled: u64,
    pub requests_failed: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionStatus {
    pub partition: TopicPartition,
    pub is_leader: bool,
    pub leader_epoch: LeaderEpoch,
    pub log_end_offset: Offset,
    pub high_watermark: Offset,
    pub size_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerConfigurationView {
    /// `None` when the broker was started without a configuration file.
    pub file_path: Option<String>,
    pub file_content: Option<String>,
    /// Every setting the running broker uses, including defaults and overrides from the
    /// environment or the command line.
    pub effective_settings: BTreeMap<String, String>,
}
