use std::path::Path;

use broker::application::broker_application::BrokerApplication;
use broker::application::broker_configuration::BrokerConfiguration;
use common::configuration::command_line_arguments::CommandLineArguments;
use common::configuration::layered_configuration::LayeredConfiguration;

const DEFAULT_CONFIGURATION_FILE: &str = "assets/broker.toml";

#[tokio::main]
async fn main() {
    if let Err(error) = run().await {
        eprintln!("{error}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let arguments = CommandLineArguments::from_environment();
    let configuration_file = match arguments.option("config") {
        Some(named_file) => Some(Path::new(named_file)),
        None => Some(Path::new(DEFAULT_CONFIGURATION_FILE)).filter(|default| default.exists()),
    };
    let configuration = LayeredConfiguration::load(configuration_file, &arguments, &[])?;
    let mut broker_configuration = BrokerConfiguration::from_configuration(&configuration)?;
    if let Some(configuration_file) = configuration_file {
        broker_configuration = broker_configuration.read_from_file(configuration_file);
    }

    BrokerApplication::new(broker_configuration).run().await?;
    Ok(())
}
