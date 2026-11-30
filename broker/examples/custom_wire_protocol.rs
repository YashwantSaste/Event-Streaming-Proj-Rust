//! Adding a wire protocol of your own, end to end.
//!
//! Run it with `cargo run -p broker --example custom_wire_protocol`.
//!
//! There are two ways to define a protocol:
//! - implement `SerdeFormat` (shown here) when a serde data format describes your wire layout;
//! - implement `WireProtocol` directly when you need full control over the bytes of a frame.
//!
//! Either way the protocol is added to a `ProtocolRegistry`, the broker lists its name under
//! `network.accepted_protocols`, and clients select it with `client.protocol`.

use std::error::Error;
use std::sync::Arc;

use broker::application::broker_application::BrokerApplication;
use broker::application::broker_configuration::BrokerConfiguration;
use client::admin_client::AdminClient;
use client::client_configuration::ClientConfiguration;
use client::cluster_client::ClusterClient;
use common::configuration::configuration::Configuration;
use common::error::protocol_error::ProtocolError;
use common::models::record::RecordPayload;
use common::models::topic::TopicSettings;
use common::protocol::protocol_registry::ProtocolRegistry;
use common::protocol::serde_wire_protocol::{SerdeFormat, SerdeWireProtocol};
use consumer::consumer_client::ConsumerClient;
use consumer::consumer_configuration::ConsumerConfiguration;
use producer::producer_client::ProducerClient;
use producer::producer_configuration::ProducerConfiguration;
use serde::Serialize;
use serde::de::DeserializeOwned;

const PROTOCOL_NAME: &str = "pretty-json";
const BROKER_PORT: &str = "19192";

/// Indented JSON: wasteful on the wire, but every frame can be read in a packet capture.
struct PrettyJsonFormat;

impl SerdeFormat for PrettyJsonFormat {
    fn name(&self) -> &str {
        PROTOCOL_NAME
    }

    fn serialize<T: Serialize>(&self, message: &T) -> Result<Vec<u8>, ProtocolError> {
        serde_json::to_vec_pretty(message)
            .map_err(|error| ProtocolError::with_cause("Failed to encode pretty JSON", error))
    }

    fn deserialize<T: DeserializeOwned>(&self, bytes: &[u8]) -> Result<T, ProtocolError> {
        serde_json::from_slice(bytes)
            .map_err(|error| ProtocolError::with_cause("Failed to decode pretty JSON", error))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let protocols =
        ProtocolRegistry::with_built_in_protocols().with(SerdeWireProtocol::new(PrettyJsonFormat));
    let data_directory = std::env::temp_dir().join("event-streaming-custom-protocol-example");
    // Every run starts from an empty broker.
    let _ = std::fs::remove_dir_all(&data_directory);

    let mut settings = Configuration::empty();
    settings.insert("broker.port", BROKER_PORT);
    settings.insert("storage.data_directory", data_directory.to_string_lossy());
    settings.insert(
        "network.accepted_protocols",
        format!("binary,{PROTOCOL_NAME}"),
    );
    settings.insert(
        "client.bootstrap_servers",
        format!("127.0.0.1:{BROKER_PORT}"),
    );
    settings.insert("client.protocol", PROTOCOL_NAME);

    let broker = BrokerApplication::new(BrokerConfiguration::from_configuration(&settings)?)
        .with_protocols(protocols.clone())
        .start()
        .await?;

    let cluster = Arc::new(ClusterClient::new(
        ClientConfiguration::from_configuration(&settings)?,
        &protocols,
    )?);
    let greetings = AdminClient::new(Arc::clone(&cluster))
        .create_topic("greetings".parse()?, TopicSettings::default())
        .await?;

    let producer = ProducerClient::new(
        Arc::clone(&cluster),
        ProducerConfiguration::from_configuration(&settings)?,
    );
    let produced = producer
        .send(
            &greetings,
            None,
            RecordPayload::new("hello over a custom protocol"),
        )
        .await?;
    println!(
        "Produced to {} at offset {}",
        produced.partition, produced.offset
    );

    let mut consumer = ConsumerClient::new(
        cluster,
        ConsumerConfiguration::from_configuration(&settings)?,
    );
    consumer.assign(vec![produced.partition.clone()]).await?;
    consumer.seek(&produced.partition, produced.offset);
    for batch in consumer.poll().await? {
        for record in batch.records {
            let payload = String::from_utf8_lossy(record.payload.bytes());
            println!(
                "Consumed from {} at offset {}: {payload}",
                batch.partition, record.offset
            );
        }
    }

    broker.shutdown().await;
    Ok(())
}
