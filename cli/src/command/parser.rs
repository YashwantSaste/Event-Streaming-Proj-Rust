use common::configuration::command_line_arguments::CommandLineArguments;

use crate::base::cli_error::CliError;
use crate::base::parsed_command::ParsedCommand;

pub struct CommandParser;

impl CommandParser {
    pub fn parse() -> Result<ParsedCommand, CliError> {
        let arguments = CommandLineArguments::from_environment();
        let name = arguments
            .positional(0)
            .ok_or_else(|| CliError::InvalidArguments("No command specified".into()))?
            .to_string();

        Ok(ParsedCommand {
            name,
            arguments: arguments.without_first_positional(),
        })
    }
}
