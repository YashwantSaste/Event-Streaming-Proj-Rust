use client::admin_client::AdminClient;
use common::configuration::configuration::Configuration;
use common::models::identifiers::TopicName;
use common::models::topic::TopicSettings;

use crate::base::base_command::BaseCommand;
use crate::base::cli_error::CliError;
use crate::base::command_result::CommandResult;
use crate::base::parsed_command::ParsedCommand;
use crate::command::command_utils::{
    client_configuration, client_error, cluster_client, invalid_arguments, runtime, success,
};

/// `create-topic --topic <name> [--partitions N] [--replication-factor N]
/// [--min-in-sync-replicas N] [--unclean-leader-election true|false] [--segment-max-bytes N]`
pub struct CreateTopicCommand {
    topic: TopicName,
    settings: TopicSettings,
    configuration: Configuration,
}

impl BaseCommand for CreateTopicCommand {
    fn execute(&self) -> Result<CommandResult, CliError> {
        let admin = AdminClient::new(cluster_client(&self.configuration)?);
        let created_topic = runtime()?
            .block_on(admin.create_topic(self.topic.clone(), self.settings.clone()))
            .map_err(client_error)?;
        Ok(success(format!("Created topic {created_topic}")))
    }

    fn create_executable_cmd(parsed_command: ParsedCommand) -> Result<Self, CliError> {
        let arguments = &parsed_command.arguments;
        let settings = TopicSettings {
            partition_count: arguments.parsed("partitions").map_err(invalid_arguments)?,
            replication_factor: arguments
                .parsed("replication-factor")
                .map_err(invalid_arguments)?,
            min_in_sync_replicas: arguments
                .parsed("min-in-sync-replicas")
                .map_err(invalid_arguments)?,
            unclean_leader_election: arguments
                .parsed("unclean-leader-election")
                .map_err(invalid_arguments)?,
            segment_max_bytes: arguments
                .parsed("segment-max-bytes")
                .map_err(invalid_arguments)?,
        };

        Ok(Self {
            topic: arguments
                .required_parsed("topic")
                .map_err(invalid_arguments)?,
            settings,
            configuration: client_configuration(&parsed_command)?,
        })
    }
}
