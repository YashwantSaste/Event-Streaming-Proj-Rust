use client::client_error::ClientError;
use client::command_line_options::ClientCommandLine;
use common::configuration::command_line_arguments::CommandLineArguments;
use common::configuration::configuration::Configuration;
use common::models::identifiers::{PartitionId, TopicName};
use common::models::partition::TopicPartition;
use common::models::record::{NewRecord, RecordKey, RecordPayload};
use common::protocol::protocol_registry::ProtocolRegistry;
use tokio::io::{AsyncBufReadExt, BufReader};

use crate::producer_client::{ProducerClient, RecordMetadata};
use crate::producer_configuration::ProducerConfiguration;

/// Publishes `--message`, or every line read from standard input, to `--topic`.
pub struct ConsoleProducer {
    producer: ProducerClient,
    topic: TopicName,
    key: Option<RecordKey>,
    explicit_partition: Option<PartitionId>,
}

impl ConsoleProducer {
    pub async fn run(
        arguments: &CommandLineArguments,
        configuration: &Configuration,
        protocols: &ProtocolRegistry,
    ) -> Result<(), ClientError> {
        let cluster = ClientCommandLine::cluster_client(configuration, protocols)?;
        let console_producer = Self {
            producer: ProducerClient::new(
                cluster,
                ProducerConfiguration::from_configuration(configuration)?,
            ),
            topic: arguments.required_parsed("topic")?,
            key: arguments.option("key").map(RecordKey::new),
            explicit_partition: arguments.parsed("partition")?,
        };

        match arguments.option("message") {
            Some(message) => console_producer.publish(message).await,
            None => console_producer.publish_standard_input_lines().await,
        }
    }

    async fn publish_standard_input_lines(&self) -> Result<(), ClientError> {
        let mut lines = BufReader::new(tokio::io::stdin()).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            self.publish(&line).await?;
        }
        Ok(())
    }

    async fn publish(&self, message: &str) -> Result<(), ClientError> {
        let payload = RecordPayload::new(message);
        let published = match self.explicit_partition {
            Some(partition_id) => {
                let partition = TopicPartition::new(self.topic.clone(), partition_id);
                let record = NewRecord::new(self.key.clone(), payload);
                self.producer.send_to_partition(partition, record).await?
            }
            None => {
                self.producer
                    .send(&self.topic, self.key.clone(), payload)
                    .await?
            }
        };
        Self::report(&published);
        Ok(())
    }

    fn report(published: &RecordMetadata) {
        println!(
            "Produced to {} at offset {}",
            published.partition, published.offset
        );
    }
}
