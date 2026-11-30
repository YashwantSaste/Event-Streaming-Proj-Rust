use std::path::Path;
use std::sync::Arc;

use common::configuration::command_line_arguments::CommandLineArguments;
use common::configuration::configuration::Configuration;
use common::configuration::layered_configuration::LayeredConfiguration;
use common::error::configuration_error::ConfigurationError;
use common::protocol::protocol_registry::ProtocolRegistry;

use crate::client_configuration::ClientConfiguration;
use crate::client_error::ClientError;
use crate::cluster_client::ClusterClient;

/// Short command-line spellings of the client settings people change most often.
/// Any other setting can be overridden with its full key, for example `--producer.linger-ms 5`.
pub const CLIENT_OPTION_ALIASES: &[(&str, &str)] = &[
    ("bootstrap-servers", "client.bootstrap_servers"),
    ("protocol", "client.protocol"),
    ("acks", "producer.acks"),
    ("partitioner", "producer.partitioner"),
    ("group", "consumer.group_id"),
    ("max-records", "consumer.fetch_max_records"),
    ("offset-reset", "consumer.auto_offset_reset"),
];

pub struct ClientCommandLine;

impl ClientCommandLine {
    pub fn configuration(
        configuration_file: Option<&Path>,
        arguments: &CommandLineArguments,
    ) -> Result<Configuration, ConfigurationError> {
        LayeredConfiguration::load(configuration_file, arguments, CLIENT_OPTION_ALIASES)
    }

    pub fn cluster_client(
        configuration: &Configuration,
        protocols: &ProtocolRegistry,
    ) -> Result<Arc<ClusterClient>, ClientError> {
        let client_configuration = ClientConfiguration::from_configuration(configuration)?;
        Ok(Arc::new(ClusterClient::new(
            client_configuration,
            protocols,
        )?))
    }
}
