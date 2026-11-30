use client::client_error::ClientError;
use client::command_line_options::ClientCommandLine;
use common::configuration::command_line_arguments::CommandLineArguments;
use common::configuration::configuration::Configuration;
use common::models::identifiers::{Offset, PartitionId, TopicName};
use common::models::partition::TopicPartition;
use common::protocol::protocol_registry::ProtocolRegistry;

use crate::consumer_client::{ConsumerClient, FetchedRecords};
use crate::consumer_configuration::ConsumerConfiguration;

/// Prints the records of `--topic` until interrupted or until `--max-messages` were printed.
///
/// Without `--partition` it reads as a member of the configured group; with it, it reads that
/// one partition, optionally starting at `--offset`.
pub struct ConsoleConsumer {
    consumer: ConsumerClient,
    commits_after_each_poll: bool,
    shows_offsets: bool,
    remaining_messages: Option<u64>,
}

impl ConsoleConsumer {
    pub async fn run(
        arguments: &CommandLineArguments,
        configuration: &Configuration,
        protocols: &ProtocolRegistry,
    ) -> Result<(), ClientError> {
        let cluster = ClientCommandLine::cluster_client(configuration, protocols)?;
        let mut consumer = ConsumerClient::new(
            cluster,
            ConsumerConfiguration::from_configuration(configuration)?,
        );

        let topic: TopicName = arguments.required_parsed("topic")?;
        match arguments.parsed::<PartitionId>("partition")? {
            Some(partition_id) => {
                let partition = TopicPartition::new(topic, partition_id);
                consumer.assign(vec![partition.clone()]).await?;
                if let Some(offset) = arguments.parsed::<Offset>("offset")? {
                    consumer.seek(&partition, offset);
                }
            }
            None => consumer.subscribe(vec![topic]).await?,
        }

        let mut console_consumer = Self {
            consumer,
            commits_after_each_poll: arguments.option("commit") == Some("true"),
            shows_offsets: arguments.has_option("show-offsets"),
            remaining_messages: arguments.parsed("max-messages")?,
        };

        let outcome = tokio::select! {
            outcome = console_consumer.print_records() => outcome,
            _ = tokio::signal::ctrl_c() => Ok(()),
        };
        console_consumer.consumer.close().await?;
        outcome
    }

    async fn print_records(&mut self) -> Result<(), ClientError> {
        while self.remaining_messages != Some(0) {
            for batch in self.consumer.poll().await? {
                self.print(&batch);
            }
            if self.commits_after_each_poll {
                self.consumer.commit().await?;
            }
        }
        Ok(())
    }

    fn print(&mut self, batch: &FetchedRecords) {
        for record in &batch.records {
            if self.remaining_messages == Some(0) {
                return;
            }
            let payload = String::from_utf8_lossy(record.payload.bytes());
            if self.shows_offsets {
                println!("{}@{}\t{payload}", batch.partition, record.offset);
            } else {
                println!("{payload}");
            }
            if let Some(remaining) = &mut self.remaining_messages {
                *remaining = remaining.saturating_sub(1);
            }
        }
    }
}
