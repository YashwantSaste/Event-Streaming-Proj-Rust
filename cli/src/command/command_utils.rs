use std::fmt::Display;
use std::path::PathBuf;
use std::sync::Arc;

use client::cluster_client::ClusterClient;
use client::command_line_options::ClientCommandLine;
use common::configuration::configuration::Configuration;
use common::constants::constants::{BROKER_CONFIG_FILE, CLIENT_CONFIG_FILE, CONFIG};
use common::protocol::protocol_registry::ProtocolRegistry;
use tokio::runtime::Runtime;

use crate::base::cli_error::CliError;
use crate::base::command_result::CommandResult;
use crate::base::parsed_command::ParsedCommand;

const ACTIVE_WORKSPACE_FILE: &str = ".es_workspace";

/// `--workspace`, else the workspace most recently initialized, else the current directory.
pub fn workspace_root(parsed_command: &ParsedCommand) -> PathBuf {
    parsed_command
        .option("workspace")
        .map(PathBuf::from)
        .or_else(active_workspace)
        .unwrap_or_else(|| PathBuf::from("."))
}

pub fn active_workspace_file() -> Option<PathBuf> {
    dirs::home_dir().map(|home| home.join(ACTIVE_WORKSPACE_FILE))
}

fn active_workspace() -> Option<PathBuf> {
    let recorded = std::fs::read_to_string(active_workspace_file()?).ok()?;
    Some(PathBuf::from(recorded.trim())).filter(|workspace| workspace.exists())
}

pub fn broker_config_path(parsed_command: &ParsedCommand) -> PathBuf {
    parsed_command
        .option("config")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            workspace_root(parsed_command)
                .join(CONFIG)
                .join(BROKER_CONFIG_FILE)
        })
}

/// Client settings from `--config` or the workspace's client file, overridden by `ES_*`
/// variables and command-line options.
pub fn client_configuration(parsed_command: &ParsedCommand) -> Result<Configuration, CliError> {
    let workspace_file = workspace_root(parsed_command)
        .join(CONFIG)
        .join(CLIENT_CONFIG_FILE);
    let configuration_file = parsed_command
        .option("config")
        .map(PathBuf::from)
        .or_else(|| Some(workspace_file).filter(|file| file.exists()));

    ClientCommandLine::configuration(configuration_file.as_deref(), &parsed_command.arguments)
        .map_err(invalid_arguments)
}

pub fn cluster_client(configuration: &Configuration) -> Result<Arc<ClusterClient>, CliError> {
    ClientCommandLine::cluster_client(configuration, &wire_protocols()).map_err(client_error)
}

pub fn wire_protocols() -> ProtocolRegistry {
    ProtocolRegistry::with_built_in_protocols()
}

pub fn runtime() -> Result<Runtime, CliError> {
    Runtime::new().map_err(|error| CliError::UnexpectedError(error.to_string()))
}

pub fn success(message: impl Into<String>) -> CommandResult {
    CommandResult {
        success: true,
        exit_code: 0,
        message: message.into(),
    }
}

pub fn invalid_arguments(error: impl Display) -> CliError {
    CliError::InvalidArguments(error.to_string())
}

pub fn client_error(error: impl Display) -> CliError {
    let message = error.to_string();
    let broker_is_unreachable =
        message.contains("Failed to connect") || message.contains("Timed out connecting");
    if broker_is_unreachable {
        CliError::UnexpectedError(format!(
            "{message}\nStart a broker first, for example: cargo run -p cli -- start-broker --workspace <workspace-path>"
        ))
    } else {
        CliError::UnexpectedError(message)
    }
}
