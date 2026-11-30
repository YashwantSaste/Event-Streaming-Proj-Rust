use std::fmt::{Display, Formatter};

use client::admin_client::AdminClient;
use common::configuration::configuration::Configuration;
use common::models::identifiers::BrokerId;
use common::protocol::response::MetadataResponse;

use crate::base::base_command::BaseCommand;
use crate::base::cli_error::CliError;
use crate::base::command_result::CommandResult;
use crate::base::parsed_command::ParsedCommand;
use crate::command::command_utils::{
    client_configuration, client_error, cluster_client, runtime, success,
};

/// Shows the controller, the brokers, and who leads and replicates every partition.
pub struct DescribeClusterCommand {
    configuration: Configuration,
}

impl BaseCommand for DescribeClusterCommand {
    fn execute(&self) -> Result<CommandResult, CliError> {
        let admin = AdminClient::new(cluster_client(&self.configuration)?);
        let metadata = runtime()?
            .block_on(admin.describe_cluster())
            .map_err(client_error)?;
        Ok(success(ClusterDescription(&metadata).to_string()))
    }

    fn create_executable_cmd(parsed_command: ParsedCommand) -> Result<Self, CliError> {
        Ok(Self {
            configuration: client_configuration(&parsed_command)?,
        })
    }
}

struct ClusterDescription<'a>(&'a MetadataResponse);

impl ClusterDescription<'_> {
    fn broker_list(brokers: &[BrokerId]) -> String {
        let broker_ids: Vec<String> = brokers.iter().map(ToString::to_string).collect();
        format!("[{}]", broker_ids.join(", "))
    }
}

impl Display for ClusterDescription<'_> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        let MetadataResponse {
            controller_id,
            cluster,
        } = self.0;

        match controller_id {
            Some(controller_id) => {
                writeln!(formatter, "Active controller: broker {controller_id}")?
            }
            None => writeln!(formatter, "Active controller: none (election in progress)")?,
        }

        writeln!(formatter, "Brokers:")?;
        for (broker_id, broker) in &cluster.brokers {
            let liveness = if broker.is_alive { "alive" } else { "dead" };
            writeln!(formatter, "  {broker_id}  {}  {liveness}", broker.address)?;
        }

        write!(formatter, "Topics:")?;
        for (topic, topic_metadata) in &cluster.topics {
            let configuration = &topic_metadata.configuration;
            write!(
                formatter,
                "\n  {topic} (replication factor {}, min in-sync replicas {})",
                configuration.replication_factor, configuration.min_in_sync_replicas
            )?;
            for (partition_id, partition) in topic_metadata.partitions.iter().enumerate() {
                let leader = partition
                    .leader
                    .map_or("none (offline)".to_string(), |leader| leader.to_string());
                write!(
                    formatter,
                    "\n    partition {partition_id}: leader {leader}, epoch {}, replicas {}, in sync {}",
                    partition.leader_epoch,
                    Self::broker_list(&partition.replicas),
                    Self::broker_list(&partition.in_sync_replicas)
                )?;
            }
        }
        Ok(())
    }
}
