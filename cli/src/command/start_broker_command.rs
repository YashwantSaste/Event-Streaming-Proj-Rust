use std::path::PathBuf;

use broker::application::broker_application::BrokerApplication;
use broker::application::broker_configuration::BrokerConfiguration;
use common::configuration::layered_configuration::LayeredConfiguration;

use crate::base::base_command::BaseCommand;
use crate::base::cli_error::CliError;
use crate::base::command_result::CommandResult;
use crate::base::parsed_command::ParsedCommand;
use crate::command::command_utils::{
    broker_config_path, invalid_arguments, runtime, success, workspace_root,
};

/// `start-broker [--workspace <path>] [--config <file>] [--<section>.<key> <value> ...]`;
/// overriding `--broker.id` and `--broker.port` runs several brokers from one configuration file.
pub struct StartBrokerCommand {
    config_path: PathBuf,
    workspace_root: PathBuf,
    parsed_command: ParsedCommand,
}

impl BaseCommand for StartBrokerCommand {
    fn execute(&self) -> Result<CommandResult, CliError> {
        let configuration = LayeredConfiguration::load(
            Some(&self.config_path),
            &self.parsed_command.arguments,
            &[],
        )
        .map_err(invalid_arguments)?;
        let broker_configuration = BrokerConfiguration::from_configuration_with_base_dir(
            &configuration,
            &self.workspace_root,
        )
        .map_err(invalid_arguments)?
        .read_from_file(&self.config_path);

        runtime()?
            .block_on(BrokerApplication::new(broker_configuration).run())
            .map_err(|error| CliError::UnexpectedError(error.to_string()))?;
        Ok(success("Broker stopped"))
    }

    fn create_executable_cmd(parsed_command: ParsedCommand) -> Result<Self, CliError> {
        Ok(Self {
            config_path: broker_config_path(&parsed_command),
            workspace_root: workspace_root(&parsed_command),
            parsed_command,
        })
    }
}
