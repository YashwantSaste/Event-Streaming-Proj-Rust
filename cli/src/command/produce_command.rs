use common::configuration::configuration::Configuration;
use producer::console_producer::ConsoleProducer;

use crate::base::base_command::BaseCommand;
use crate::base::cli_error::CliError;
use crate::base::command_result::CommandResult;
use crate::base::parsed_command::ParsedCommand;
use crate::command::command_utils::{
    client_configuration, client_error, runtime, success, wire_protocols,
};

/// `produce --topic <name> [--message <text>] [--key <key>] [--partition N]`;
/// without `--message` every line of standard input becomes a record.
pub struct ProduceCommand {
    parsed_command: ParsedCommand,
    configuration: Configuration,
}

impl BaseCommand for ProduceCommand {
    fn execute(&self) -> Result<CommandResult, CliError> {
        let protocols = wire_protocols();
        let publishing = ConsoleProducer::run(
            &self.parsed_command.arguments,
            &self.configuration,
            &protocols,
        );
        runtime()?.block_on(publishing).map_err(client_error)?;
        Ok(success(""))
    }

    fn create_executable_cmd(parsed_command: ParsedCommand) -> Result<Self, CliError> {
        Ok(Self {
            configuration: client_configuration(&parsed_command)?,
            parsed_command,
        })
    }
}
