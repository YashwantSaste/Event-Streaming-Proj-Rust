use std::time::Duration;

use common::configuration::configuration::Configuration;
use common::error::configuration_error::ConfigurationError;

/// The `[gateway]` section. The gateway reaches the cluster as a client, so the `[client]`,
/// `[producer]` and `[consumer]` sections apply to it as well.
#[derive(Debug, Clone)]
pub struct GatewayConfiguration {
    pub bind_address: String,
    /// Required from every caller of the API. `None` makes the gateway generate one at start.
    pub access_token: Option<String>,
    pub metrics_sample_interval: Duration,
    pub metrics_history_samples: usize,
    /// How long cluster state may be reused before brokers are asked again.
    pub observation_max_age: Duration,
    /// A consumer created over HTTP is closed after this long without a request.
    pub consumer_idle_timeout: Duration,
}

impl GatewayConfiguration {
    pub fn from_configuration(configuration: &Configuration) -> Result<Self, ConfigurationError> {
        // Reachable from this machine only unless the operator decides otherwise.
        let host = configuration.get_or("gateway.host", "127.0.0.1");
        let port: u16 = configuration.parsed_or("gateway.port", 8080)?;

        Ok(Self {
            bind_address: format!("{host}:{port}"),
            access_token: configuration
                .get("gateway.access_token")
                .filter(|token| !token.is_empty())
                .map(str::to_string),
            metrics_sample_interval: configuration
                .milliseconds_or("gateway.metrics_sample_interval_ms", 5_000)?,
            metrics_history_samples: configuration
                .parsed_or("gateway.metrics_history_samples", 720_usize)?
                .max(2),
            observation_max_age: configuration
                .milliseconds_or("gateway.observation_max_age_ms", 1_000)?,
            consumer_idle_timeout: configuration
                .milliseconds_or("gateway.consumer_idle_timeout_ms", 300_000)?,
        })
    }
}
