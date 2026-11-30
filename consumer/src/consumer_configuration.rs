use std::fmt::{Display, Formatter};
use std::str::FromStr;
use std::time::Duration;

use common::configuration::configuration::Configuration;
use common::error::application_error::ApplicationError;
use common::error::configuration_error::ConfigurationError;
use common::models::identifiers::ConsumerGroupId;

/// Where to start reading a partition for which the group has no committed offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OffsetReset {
    Earliest,
    Latest,
}

impl OffsetReset {
    const EARLIEST: &'static str = "earliest";
    const LATEST: &'static str = "latest";
}

impl Display for OffsetReset {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Earliest => Self::EARLIEST,
            Self::Latest => Self::LATEST,
        })
    }
}

impl FromStr for OffsetReset {
    type Err = ApplicationError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            Self::EARLIEST => Ok(Self::Earliest),
            Self::LATEST => Ok(Self::Latest),
            other => Err(ApplicationError::new(format!(
                "Unknown offset reset '{other}', expected 'earliest' or 'latest'"
            ))),
        }
    }
}

/// The `[consumer]` section.
#[derive(Debug, Clone)]
pub struct ConsumerConfiguration {
    pub group_id: ConsumerGroupId,
    /// The group gives this consumer's partitions away after this long without a heartbeat.
    pub session_timeout: Duration,
    pub heartbeat_interval: Duration,
    pub offset_reset: OffsetReset,
    pub fetch_max_records: u32,
    pub fetch_max_bytes: u32,
    /// How long a poll waits for new records when none are available.
    pub fetch_max_wait: Duration,
    /// `None` leaves committing entirely to the application.
    pub auto_commit_interval: Option<Duration>,
}

impl ConsumerConfiguration {
    pub fn from_configuration(configuration: &Configuration) -> Result<Self, ConfigurationError> {
        let auto_commit_enabled = configuration.parsed_or("consumer.enable_auto_commit", false)?;
        let auto_commit_interval =
            configuration.milliseconds_or("consumer.auto_commit_interval_ms", 5_000)?;

        Ok(Self {
            group_id: configuration.parsed_or(
                "consumer.group_id",
                ConsumerGroupId::new("default").expect("the default group id is valid"),
            )?,
            session_timeout: configuration
                .milliseconds_or("consumer.session_timeout_ms", 10_000)?,
            heartbeat_interval: configuration
                .milliseconds_or("consumer.heartbeat_interval_ms", 1_000)?,
            offset_reset: configuration
                .parsed_or("consumer.auto_offset_reset", OffsetReset::Earliest)?,
            fetch_max_records: configuration.parsed_or("consumer.fetch_max_records", 500)?,
            fetch_max_bytes: configuration.parsed_or("consumer.fetch_max_bytes", 1_048_576)?,
            fetch_max_wait: configuration.milliseconds_or("consumer.fetch_max_wait_ms", 500)?,
            auto_commit_interval: auto_commit_enabled.then_some(auto_commit_interval),
        })
    }
}
