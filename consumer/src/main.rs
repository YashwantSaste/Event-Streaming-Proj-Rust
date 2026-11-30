use std::path::Path;

use client::command_line_options::ClientCommandLine;
use common::configuration::command_line_arguments::CommandLineArguments;
use common::protocol::protocol_registry::ProtocolRegistry;
use consumer::console_consumer::ConsoleConsumer;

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
    let configuration = ClientCommandLine::configuration(configuration_file, &arguments)?;
    let protocols = ProtocolRegistry::with_built_in_protocols();

    ConsoleConsumer::run(&arguments, &configuration, &protocols).await?;
    Ok(())
}
