use std::path::Path;

use client::command_line_options::CLIENT_OPTION_ALIASES;
use common::configuration::command_line_arguments::CommandLineArguments;
use common::configuration::layered_configuration::LayeredConfiguration;
use gateway::gateway_application::GatewayApplication;

#[tokio::main]
async fn main() {
    if let Err(error) = run().await {
        eprintln!("{error}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let arguments = CommandLineArguments::from_environment();
    let configuration_file = arguments.option("config").map(Path::new);
    let settings =
        LayeredConfiguration::load(configuration_file, &arguments, CLIENT_OPTION_ALIASES)?;

    GatewayApplication::new(settings).run().await?;
    Ok(())
}
