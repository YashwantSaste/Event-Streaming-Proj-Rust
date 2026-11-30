use std::path::Path;

use crate::configuration::command_line_arguments::CommandLineArguments;
use crate::configuration::composite_configuration_reader::CompositeConfigurationReader;
use crate::configuration::configuration::Configuration;
use crate::configuration::configuration_reader::ConfigurationReader;
use crate::configuration::environment_configuration_reader::EnvironmentConfigurationReader;
use crate::configuration::toml_configuration_reader::TomlConfigurationReader;
use crate::error::configuration_error::ConfigurationError;
use crate::filesystem::local_file_system::LocalFileSystem;

pub const ENVIRONMENT_PREFIX: &str = "ES";

/// Builds the effective configuration every binary uses, later sources overriding earlier ones:
/// the configuration file, then `ES_*` environment variables, then command-line options.
/// A configuration file that is named must exist.
pub struct LayeredConfiguration;

impl LayeredConfiguration {
    pub fn load(
        configuration_file: Option<&Path>,
        arguments: &CommandLineArguments,
        option_aliases: &[(&str, &str)],
    ) -> Result<Configuration, ConfigurationError> {
        let mut layers: Vec<Box<dyn ConfigurationReader>> = Vec::new();
        if let Some(path) = configuration_file {
            layers.push(Box::new(TomlConfigurationReader::new(
                LocalFileSystem::new(),
                path.to_path_buf(),
            )));
        }
        layers.push(Box::new(EnvironmentConfigurationReader::new(
            ENVIRONMENT_PREFIX,
        )));
        layers.push(Box::new(arguments.configuration_overrides(option_aliases)));

        CompositeConfigurationReader::new(layers).read()
    }
}
