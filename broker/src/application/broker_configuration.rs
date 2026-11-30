use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use common::configuration::configuration::Configuration;
use common::error::configuration_error::ConfigurationError;
use common::logging::log_level::LogLevel;
use common::models::cluster::BrokerAddress;
use common::models::identifiers::BrokerId;
use common::models::topic::TopicConfiguration;
use common::network::connection_settings::ConnectionSettings;
use common::protocol::serde_wire_protocol::{BINARY_PROTOCOL_NAME, JSON_PROTOCOL_NAME};

use crate::consensus::quorum_settings::QuorumSettings;
use crate::controller::controller_gateway::ForwardingSettings;
use crate::controller::controller_service::ControllerSettings;
use crate::network::broker_server::ServerSettings;
use crate::network::request_router::RequestLimits;
use crate::operations::operations_service::ConfigurationSource;
use crate::replication::replica_manager::ReplicationSettings;
use crate::storage::partition_log::LogSettings;

const VOTER_ID_SEPARATOR: char = '@';
/// A fetch response has to fit a frame even in a verbose wire protocol.
const FRAME_BYTES_PER_FETCH_BYTE: usize = 8;

/// Everything one broker needs to run, read from `broker.toml`, `ES_*` variables and options.
#[derive(Debug, Clone)]
pub struct BrokerConfiguration {
    pub broker_id: BrokerId,
    pub bind_address: String,
    /// The address other brokers and clients are told to connect to.
    pub advertised_address: BrokerAddress,
    pub heartbeat_interval: Duration,
    pub data_directory: PathBuf,
    pub accepted_protocols: Vec<String>,
    pub inter_broker_protocol: String,
    pub inter_broker_connection: ConnectionSettings,
    pub server: ServerSettings,
    pub request_limits: RequestLimits,
    pub quorum: QuorumSettings,
    pub controller: ControllerSettings,
    pub forwarding: ForwardingSettings,
    pub replication: ReplicationSettings,
    pub log: LogSettings,
    pub log_level: LogLevel,
    pub log_file: Option<PathBuf>,
    /// How many recent log lines the broker keeps in memory for remote viewing.
    pub log_history_lines: usize,
    pub source: ConfigurationSource,
}

impl BrokerConfiguration {
    pub fn from_configuration(configuration: &Configuration) -> Result<Self, ConfigurationError> {
        Self::from_configuration_with_base_dir(configuration, Path::new("."))
    }

    /// Relative paths in the configuration are resolved against `base_directory`.
    pub fn from_configuration_with_base_dir(
        configuration: &Configuration,
        base_directory: &Path,
    ) -> Result<Self, ConfigurationError> {
        let broker_id: BrokerId = configuration.parsed_or("broker.id", BrokerId::new(1))?;
        let host = configuration.get_or("broker.host", "127.0.0.1");
        let port: u16 = configuration.parsed_or("broker.port", 9092)?;
        let advertised_address =
            configuration.parsed_or("broker.advertised_address", BrokerAddress::new(host, port))?;

        let inter_broker_connection =
            ConnectionSettings::from_configuration(configuration, "network")?;
        let quorum = Self::quorum_settings(configuration, broker_id, &advertised_address)?;
        let default_data_directory = format!("data/broker-{broker_id}");
        let heartbeat_interval =
            configuration.milliseconds_or("broker.heartbeat_interval_ms", 1_000)?;
        let broker_session_timeout =
            configuration.milliseconds_or("broker.session_timeout_ms", 6_000)?;
        let default_topic = Self::default_topic(configuration)?;

        let mut broker_configuration = Self {
            broker_id,
            bind_address: format!("{host}:{port}"),
            advertised_address,
            heartbeat_interval,
            data_directory: base_directory
                .join(configuration.get_or("storage.data_directory", &default_data_directory)),
            accepted_protocols: Self::accepted_protocols(configuration),
            inter_broker_protocol: configuration
                .get_or("cluster.inter_broker_protocol", BINARY_PROTOCOL_NAME)
                .to_string(),
            server: ServerSettings {
                max_frame_bytes: inter_broker_connection.max_frame_bytes,
                max_in_flight_requests_per_connection: configuration
                    .parsed_or("network.max_in_flight_requests_per_connection", 128)?,
                handshake_timeout: configuration
                    .milliseconds_or("network.handshake_timeout_ms", 5_000)?,
            },
            request_limits: RequestLimits {
                long_poll_limit: configuration
                    .milliseconds_or("network.long_poll_limit_ms", 30_000)?,
                fetch_max_bytes: inter_broker_connection.max_frame_bytes
                    / FRAME_BYTES_PER_FETCH_BYTE,
            },
            forwarding: ForwardingSettings {
                patience: inter_broker_connection.request_timeout,
                retry_interval: quorum.heartbeat_interval,
            },
            replication: ReplicationSettings {
                fetch_max_wait: configuration
                    .milliseconds_or("replication.fetch_max_wait_ms", 500)?,
                fetch_max_bytes: configuration
                    .parsed_or("replication.fetch_max_bytes", 1_048_576)?,
                replica_lag_max: configuration
                    .milliseconds_or("replication.replica_lag_max_ms", 10_000)?,
                in_sync_check_interval: configuration
                    .milliseconds_or("replication.in_sync_check_interval_ms", 1_000)?,
                retry_backoff: configuration
                    .milliseconds_or("replication.retry_backoff_ms", 200)?,
            },
            log: LogSettings {
                segment_max_bytes: default_topic.segment_max_bytes,
                index_interval_bytes: configuration
                    .parsed_or("storage.index_interval_bytes", 4_096)?,
                sync_on_append: configuration.parsed_or("storage.sync_on_append", true)?,
            },
            controller: ControllerSettings {
                broker_session_timeout,
                session_check_interval: broker_session_timeout / 4,
                default_topic,
            },
            log_level: configuration.parsed_or("logging.level", LogLevel::Info)?,
            log_file: configuration
                .get("logging.file")
                .map(|file| base_directory.join(file)),
            log_history_lines: configuration.parsed_or("logging.history_lines", 1_000)?,
            source: ConfigurationSource {
                file: None,
                base_directory: base_directory.to_path_buf(),
                effective_settings: BTreeMap::new(),
            },
            inter_broker_connection,
            quorum,
        };
        broker_configuration.source.effective_settings = configuration.resolved_settings();
        Ok(broker_configuration)
    }

    /// Names the file the settings were read from, which lets an operator edit it remotely.
    pub fn read_from_file(mut self, configuration_file: &Path) -> Self {
        self.source.file = Some(configuration_file.to_path_buf());
        self
    }

    fn accepted_protocols(configuration: &Configuration) -> Vec<String> {
        let mut accepted = configuration.list("network.accepted_protocols");
        if accepted.is_empty() {
            accepted = vec![
                BINARY_PROTOCOL_NAME.to_string(),
                JSON_PROTOCOL_NAME.to_string(),
            ];
        }
        configuration.remember_resolved("network.accepted_protocols", accepted.join(","));
        accepted
    }

    fn quorum_settings(
        configuration: &Configuration,
        broker_id: BrokerId,
        advertised_address: &BrokerAddress,
    ) -> Result<QuorumSettings, ConfigurationError> {
        let mut voters = Self::controller_voters(configuration)?;
        if voters.is_empty() {
            // Without configured voters the broker forms a single-broker cluster on its own.
            voters.insert(broker_id, advertised_address.clone());
        }
        let listed_voters: Vec<String> = voters
            .iter()
            .map(|(voter, address)| format!("{voter}{VOTER_ID_SEPARATOR}{address}"))
            .collect();
        configuration.remember_resolved("cluster.controller_voters", listed_voters.join(","));

        let election_timeout_min =
            configuration.milliseconds_or("controller.election_timeout_min_ms", 1_500)?;
        let election_timeout_max =
            configuration.milliseconds_or("controller.election_timeout_max_ms", 3_000)?;
        if election_timeout_max < election_timeout_min {
            return Err(ConfigurationError::new(
                "controller.election_timeout_max_ms must not be below controller.election_timeout_min_ms",
            ));
        }

        Ok(QuorumSettings {
            broker_id,
            voters,
            election_timeout_min,
            election_timeout_max,
            heartbeat_interval: configuration
                .milliseconds_or("controller.heartbeat_interval_ms", 300)?,
            proposal_timeout: configuration
                .milliseconds_or("controller.proposal_timeout_ms", 5_000)?,
            snapshot_entry_threshold: configuration
                .parsed_or("controller.snapshot_entry_threshold", 10_000)?,
            max_entries_per_append: configuration
                .parsed_or("controller.max_entries_per_append", 512_usize)?
                .max(1),
        })
    }

    /// Parses `cluster.controller_voters`, for example `1@10.0.0.1:9092,2@10.0.0.2:9092`.
    fn controller_voters(
        configuration: &Configuration,
    ) -> Result<BTreeMap<BrokerId, BrokerAddress>, ConfigurationError> {
        configuration
            .list("cluster.controller_voters")
            .iter()
            .map(|voter| {
                let invalid = |reason: String| {
                    ConfigurationError::new(format!(
                        "Invalid cluster.controller_voters entry '{voter}': {reason}"
                    ))
                };
                let (broker_id, address) = voter
                    .split_once(VOTER_ID_SEPARATOR)
                    .ok_or_else(|| invalid("expected <broker id>@<host>:<port>".to_string()))?;
                let broker_id = broker_id
                    .parse::<BrokerId>()
                    .map_err(|error| invalid(error.to_string()))?;
                let address = address
                    .parse::<BrokerAddress>()
                    .map_err(|error| invalid(error.to_string()))?;
                Ok((broker_id, address))
            })
            .collect()
    }

    fn default_topic(
        configuration: &Configuration,
    ) -> Result<TopicConfiguration, ConfigurationError> {
        let default_topic = TopicConfiguration {
            partition_count: configuration.parsed_or("topic.default_partition_count", 1)?,
            replication_factor: configuration.parsed_or("topic.default_replication_factor", 1)?,
            min_in_sync_replicas: configuration
                .parsed_or("topic.default_min_in_sync_replicas", 1)?,
            unclean_leader_election: configuration
                .parsed_or("topic.unclean_leader_election", false)?,
            segment_max_bytes: configuration.parsed_or("storage.segment_max_bytes", 67_108_864)?,
        };
        Ok(default_topic.validated()?)
    }
}
