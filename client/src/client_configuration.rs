use std::time::Duration;

use common::configuration::configuration::Configuration;
use common::error::configuration_error::ConfigurationError;
use common::models::cluster::BrokerAddress;
use common::network::connection_settings::ConnectionSettings;
use common::protocol::serde_wire_protocol::BINARY_PROTOCOL_NAME;

use crate::retry_policy::RetryPolicy;

const DEFAULT_BOOTSTRAP_SERVERS: &str = "127.0.0.1:9092";

/// The `[client]` section shared by producers, consumers and admin tools.
#[derive(Debug, Clone)]
pub struct ClientConfiguration {
    /// Any reachable broker is enough; the rest of the cluster is discovered from it.
    pub bootstrap_servers: Vec<BrokerAddress>,
    pub protocol: String,
    pub connection: ConnectionSettings,
    pub retry_policy: RetryPolicy,
    pub metadata_max_age: Duration,
}

impl ClientConfiguration {
    pub fn from_configuration(configuration: &Configuration) -> Result<Self, ConfigurationError> {
        let mut configuration = configuration.clone();
        if configuration.list("client.bootstrap_servers").is_empty() {
            configuration.insert("client.bootstrap_servers", DEFAULT_BOOTSTRAP_SERVERS);
        }

        Ok(Self {
            bootstrap_servers: configuration.parsed_list("client.bootstrap_servers")?,
            protocol: configuration
                .get_or("client.protocol", BINARY_PROTOCOL_NAME)
                .to_string(),
            connection: ConnectionSettings::from_configuration(&configuration, "client")?,
            retry_policy: RetryPolicy {
                max_attempts: configuration.parsed_or("client.retry_max_attempts", 10)?,
                initial_backoff: configuration
                    .milliseconds_or("client.retry_initial_backoff_ms", 100)?,
                max_backoff: configuration.milliseconds_or("client.retry_max_backoff_ms", 2_000)?,
            },
            metadata_max_age: configuration
                .milliseconds_or("client.metadata_max_age_ms", 30_000)?,
        })
    }
}
