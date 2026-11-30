use common::configuration::configuration::Configuration;
use consumer::console_consumer::ConsoleConsumer;

use crate::base::base_command::BaseCommand;
use crate::base::cli_error::CliError;
use crate::base::command_result::CommandResult;
use crate::base::parsed_command::ParsedCommand;
use crate::command::command_utils::{
    client_configuration, client_error, runtime, success, wire_protocols,
};

/// `consume --topic <name> [--group <id>] [--partition N [--offset N]] [--commit true]
/// [--max-messages N] [--show-offsets]`
pub struct ConsumeCommand {
    parsed_command: ParsedCommand,
    configuration: Configuration,
}

impl BaseCommand for ConsumeCommand {
    fn execute(&self) -> Result<CommandResult, CliError> {
        let protocols = wire_protocols();
        let consuming = ConsoleConsumer::run(
            &self.parsed_command.arguments,
            &self.configuration,
            &protocols,
        );
        runtime()?.block_on(consuming).map_err(client_error)?;
        Ok(success(""))
    }

    fn create_executable_cmd(parsed_command: ParsedCommand) -> Result<Self, CliError> {
        Ok(Self {
            configuration: client_configuration(&parsed_command)?,
            parsed_command,
        })
    }
}
