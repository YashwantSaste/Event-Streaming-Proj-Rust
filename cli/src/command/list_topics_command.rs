use client::admin_client::AdminClient;
use common::configuration::configuration::Configuration;

use crate::base::base_command::BaseCommand;
use crate::base::cli_error::CliError;
use crate::base::command_result::CommandResult;
use crate::base::parsed_command::ParsedCommand;
use crate::command::command_utils::{
    client_configuration, client_error, cluster_client, runtime, success,
};

pub struct ListTopicsCommand {
    configuration: Configuration,
}

impl BaseCommand for ListTopicsCommand {
    fn execute(&self) -> Result<CommandResult, CliError> {
        let admin = AdminClient::new(cluster_client(&self.configuration)?);
        let topics = runtime()?
            .block_on(admin.list_topics())
            .map_err(client_error)?;

        let message = if topics.is_empty() {
            "No topics found".to_string()
        } else {
            let topic_names: Vec<String> = topics.iter().map(ToString::to_string).collect();
            topic_names.join("\n")
        };
        Ok(success(message))
    }

    fn create_executable_cmd(parsed_command: ParsedCommand) -> Result<Self, CliError> {
        Ok(Self {
            configuration: client_configuration(&parsed_command)?,
        })
    }
}
