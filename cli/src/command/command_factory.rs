use crate::base::base_command::BaseCommand;
use crate::base::cli_error::CliError;
use crate::base::parsed_command::ParsedCommand;
use crate::command::consume_command::ConsumeCommand;
use crate::command::create_topic_command::CreateTopicCommand;
use crate::command::describe_cluster_command::DescribeClusterCommand;
use crate::command::init_workspace::InitCommand;
use crate::command::list_topics_command::ListTopicsCommand;
use crate::command::produce_command::ProduceCommand;
use crate::command::start_broker_command::StartBrokerCommand;
use crate::command::start_gateway_command::StartGatewayCommand;

pub struct CommandFactory;

impl CommandFactory {
    pub fn create(parsed_command: ParsedCommand) -> Result<Box<dyn BaseCommand>, CliError> {
        match parsed_command.name.as_str() {
            "init" => Self::boxed::<InitCommand>(parsed_command),
            "start-broker" => Self::boxed::<StartBrokerCommand>(parsed_command),
            "start-gateway" => Self::boxed::<StartGatewayCommand>(parsed_command),
            "create-topic" => Self::boxed::<CreateTopicCommand>(parsed_command),
            "list-topics" => Self::boxed::<ListTopicsCommand>(parsed_command),
            "describe-cluster" => Self::boxed::<DescribeClusterCommand>(parsed_command),
            "produce" => Self::boxed::<ProduceCommand>(parsed_command),
            "consume" => Self::boxed::<ConsumeCommand>(parsed_command),
            command => Err(CliError::UnsupportedCommand(command.to_string())),
        }
    }

    fn boxed<C>(parsed_command: ParsedCommand) -> Result<Box<dyn BaseCommand>, CliError>
    where
        C: BaseCommand + 'static,
    {
        Ok(Box::new(C::create_executable_cmd(parsed_command)?))
    }
}
