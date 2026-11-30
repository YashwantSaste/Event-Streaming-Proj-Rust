use common::configuration::configuration::Configuration;
use gateway::gateway_application::GatewayApplication;

use crate::base::base_command::BaseCommand;
use crate::base::cli_error::CliError;
use crate::base::command_result::CommandResult;
use crate::base::parsed_command::ParsedCommand;
use crate::command::command_utils::{client_configuration, runtime, success};

/// `start-gateway [--workspace <path>] [--config <file>] [--bootstrap-servers <list>]
/// [--gateway.port <port>] [--gateway.access_token <token>] [--<section>.<key> <value> ...]`;
/// serves the HTTP API and the web console in front of the cluster.
pub struct StartGatewayCommand {
    configuration: Configuration,
}

impl BaseCommand for StartGatewayCommand {
    fn execute(&self) -> Result<CommandResult, CliError> {
        runtime()?
            .block_on(GatewayApplication::new(self.configuration.clone()).run())
            .map_err(|error| CliError::UnexpectedError(error.to_string()))?;
        Ok(success("Gateway stopped"))
    }

    fn create_executable_cmd(parsed_command: ParsedCommand) -> Result<Self, CliError> {
        Ok(Self {
            configuration: client_configuration(&parsed_command)?,
        })
    }
}
