//! Runs real brokers inside the test process, each with its own port and data directory.

#![allow(dead_code)]

use std::collections::BTreeMap;
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use broker::application::broker_application::{BrokerApplication, RunningBroker};
use broker::application::broker_configuration::BrokerConfiguration;
use client::admin_client::AdminClient;
use client::client_configuration::ClientConfiguration;
use client::cluster_client::ClusterClient;
use common::configuration::configuration::Configuration;
use common::models::cluster::PartitionMetadata;
use common::models::identifiers::{BrokerId, PartitionId, TopicName};
use common::models::partition::TopicPartition;
use common::models::topic::TopicSettings;
use common::protocol::protocol_registry::ProtocolRegistry;
use consumer::consumer_client::ConsumerClient;
use consumer::consumer_configuration::ConsumerConfiguration;
use producer::producer_client::ProducerClient;
use producer::producer_configuration::ProducerConfiguration;

#[path = "../../src/storage/test_directory.rs"]
mod test_directory;
use test_directory::TestDirectory;

const PATIENCE: Duration = Duration::from_secs(20);

/// Short timeouts so that failures are detected, and leaders replaced, within a second.
const FAST_FAILOVER: &[(&str, &str)] = &[
    ("controller.election_timeout_min_ms", "150"),
    ("controller.election_timeout_max_ms", "300"),
    ("controller.heartbeat_interval_ms", "30"),
    ("broker.heartbeat_interval_ms", "50"),
    ("broker.session_timeout_ms", "600"),
    ("replication.fetch_max_wait_ms", "100"),
    ("replication.replica_lag_max_ms", "600"),
    ("replication.in_sync_check_interval_ms", "100"),
    ("replication.retry_backoff_ms", "50"),
    ("network.connect_timeout_ms", "500"),
    ("network.request_timeout_ms", "2000"),
    ("storage.sync_on_append", "false"),
    ("logging.level", "error"),
];

const PATIENT_CLIENT: &[(&str, &str)] = &[
    ("client.connect_timeout_ms", "500"),
    ("client.request_timeout_ms", "3000"),
    ("client.retry_max_attempts", "30"),
    ("client.retry_initial_backoff_ms", "50"),
    ("client.retry_max_backoff_ms", "250"),
    ("consumer.heartbeat_interval_ms", "50"),
    ("consumer.session_timeout_ms", "800"),
    ("consumer.fetch_max_wait_ms", "100"),
];

pub struct TestCluster {
    directory: TestDirectory,
    protocols: ProtocolRegistry,
    broker_configurations: BTreeMap<u32, Configuration>,
    running_brokers: BTreeMap<u32, RunningBroker>,
    bootstrap_servers: String,
}

impl TestCluster {
    pub async fn start(broker_count: u32) -> Self {
        let protocols = ProtocolRegistry::with_built_in_protocols();
        Self::start_customized(broker_count, &[], protocols).await
    }

    /// Every broker is a controller voter. `broker_settings` override the fast-failover defaults.
    pub async fn start_customized(
        broker_count: u32,
        broker_settings: &[(&str, &str)],
        protocols: ProtocolRegistry,
    ) -> Self {
        let directory = TestDirectory::new("cluster");
        let ports: Vec<u16> = (0..broker_count).map(|_| Self::unused_port()).collect();
        let addresses: Vec<String> = ports
            .iter()
            .map(|port| format!("127.0.0.1:{port}"))
            .collect();
        let controller_voters = (1..=broker_count)
            .zip(&addresses)
            .map(|(broker_id, address)| format!("{broker_id}@{address}"))
            .collect::<Vec<_>>()
            .join(",");

        let broker_configurations = (1..=broker_count)
            .zip(&ports)
            .map(|(broker_id, port)| {
                let data_directory = directory.path().join(format!("broker-{broker_id}"));
                let mut configuration = Configuration::empty();
                configuration.insert("broker.id", broker_id.to_string());
                configuration.insert("broker.port", port.to_string());
                configuration.insert("cluster.controller_voters", controller_voters.clone());
                configuration.insert("storage.data_directory", data_directory.to_string_lossy());
                for (key, value) in FAST_FAILOVER.iter().chain(broker_settings) {
                    configuration.insert(*key, *value);
                }
                (broker_id, configuration)
            })
            .collect();

        let mut cluster = Self {
            directory,
            protocols,
            broker_configurations,
            running_brokers: BTreeMap::new(),
            bootstrap_servers: addresses.join(","),
        };
        for broker_id in 1..=broker_count {
            cluster.start_broker(broker_id).await;
        }
        cluster.wait_until_running_brokers_are_registered().await;
        cluster
    }

    /// A broker joins the cluster with its first heartbeat, shortly after it starts listening.
    pub async fn wait_until_running_brokers_are_registered(&self) {
        let client = self.client(&self.client_settings(&[]));
        eventually("every running broker is registered", || async {
            let cluster = client.refresh_cluster_metadata().await.ok()?;
            let all_registered = self
                .running_broker_ids()
                .into_iter()
                .all(|broker_id| cluster.is_broker_alive(BrokerId::new(broker_id)));
            all_registered.then_some(())
        })
        .await;
    }

    pub async fn start_broker(&mut self, broker_id: u32) {
        let configuration = &self.broker_configurations[&broker_id];
        let configuration_file = self.broker_configuration_file(broker_id);
        if !configuration_file.exists() {
            std::fs::write(&configuration_file, "# settings of a test broker\n")
                .expect("the test directory is writable");
        }
        let broker_configuration = BrokerConfiguration::from_configuration(configuration)
            .expect("the test broker configuration is valid")
            .read_from_file(&configuration_file);
        let broker = BrokerApplication::new(broker_configuration)
            .with_protocols(self.protocols.clone())
            .start()
            .await
            .expect("the test broker starts");
        self.running_brokers.insert(broker_id, broker);
    }

    /// Starts a broker that was not part of the cluster so far. It is not a controller voter:
    /// it joins by registering with the existing voters.
    pub async fn add_broker(&mut self) -> u32 {
        let (existing_broker, existing_configuration) = self
            .broker_configurations
            .last_key_value()
            .expect("the cluster has a broker to take settings from");
        let broker_id = existing_broker + 1;
        let data_directory = self.directory.path().join(format!("broker-{broker_id}"));

        let mut configuration = existing_configuration.clone();
        configuration.insert("broker.id", broker_id.to_string());
        configuration.insert("broker.port", Self::unused_port().to_string());
        configuration.insert("storage.data_directory", data_directory.to_string_lossy());
        self.broker_configurations.insert(broker_id, configuration);

        self.start_broker(broker_id).await;
        self.wait_until_running_brokers_are_registered().await;
        broker_id
    }

    pub async fn stop_broker(&mut self, broker_id: u32) {
        if let Some(broker) = self.running_brokers.remove(&broker_id) {
            broker.shutdown().await;
        }
    }

    pub async fn stop(mut self) {
        for broker_id in self.running_broker_ids() {
            self.stop_broker(broker_id).await;
        }
    }

    pub fn running_broker_ids(&self) -> Vec<u32> {
        self.running_brokers.keys().copied().collect()
    }

    pub async fn active_controller(&self) -> u32 {
        eventually("a controller is elected", || async {
            self.running_brokers
                .iter()
                .find(|(_, broker)| broker.is_active_controller())
                .map(|(broker_id, _)| *broker_id)
        })
        .await
    }

    pub fn broker_address(&self, broker_id: u32) -> String {
        self.broker_configurations[&broker_id]
            .get("broker.port")
            .map(|port| format!("127.0.0.1:{port}"))
            .expect("every test broker has a port")
    }

    /// Settings for a client that keeps retrying through a failover.
    pub fn client_settings(&self, overrides: &[(&str, &str)]) -> Configuration {
        let mut configuration = Configuration::empty();
        configuration.insert("client.bootstrap_servers", self.bootstrap_servers.clone());
        for (key, value) in PATIENT_CLIENT.iter().chain(overrides) {
            configuration.insert(*key, *value);
        }
        configuration
    }

    pub fn client(&self, settings: &Configuration) -> Arc<ClusterClient> {
        let client_configuration =
            ClientConfiguration::from_configuration(settings).expect("valid client settings");
        Arc::new(
            ClusterClient::new(client_configuration, &self.protocols)
                .expect("the client's wire protocol is registered"),
        )
    }

    pub fn producer(&self, overrides: &[(&str, &str)]) -> ProducerClient {
        let settings = self.client_settings(overrides);
        let producer_configuration =
            ProducerConfiguration::from_configuration(&settings).expect("valid producer settings");
        ProducerClient::new(self.client(&settings), producer_configuration)
    }

    pub fn consumer(&self, overrides: &[(&str, &str)]) -> ConsumerClient {
        let settings = self.client_settings(overrides);
        let consumer_configuration =
            ConsumerConfiguration::from_configuration(&settings).expect("valid consumer settings");
        ConsumerClient::new(self.client(&settings), consumer_configuration)
    }

    pub fn broker_configuration_file(&self, broker_id: u32) -> PathBuf {
        self.directory
            .path()
            .join(format!("broker-{broker_id}.toml"))
    }

    pub fn admin(&self) -> AdminClient {
        AdminClient::new(self.client(&self.client_settings(&[])))
    }

    pub async fn create_topic(&self, name: &str, settings: TopicSettings) -> TopicName {
        self.admin()
            .create_topic(topic(name), settings)
            .await
            .expect("the topic is created")
    }

    /// Waits until the partition has a live leader and exactly `in_sync_replica_count` in-sync replicas.
    pub async fn settled_partition(
        &self,
        partition: &TopicPartition,
        in_sync_replica_count: usize,
    ) -> PartitionMetadata {
        let client = self.client(&self.client_settings(&[]));
        eventually("the in-sync replicas settle", || async {
            let cluster = client.refresh_cluster_metadata().await.ok()?;
            let metadata = cluster.partition(partition)?;
            let leader_is_alive = metadata
                .leader
                .is_some_and(|leader| cluster.is_broker_alive(leader));
            let is_settled =
                leader_is_alive && metadata.in_sync_replicas.len() == in_sync_replica_count;
            is_settled.then(|| metadata.clone())
        })
        .await
    }

    /// True once the broker replaced the start of its metadata log with a snapshot.
    pub fn has_compacted_metadata_log(&self, broker_id: u32) -> bool {
        self.directory
            .path()
            .join(format!("broker-{broker_id}"))
            .join("metadata")
            .join("snapshot")
            .exists()
    }

    fn unused_port() -> u16 {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("a local port is free");
        probe
            .local_addr()
            .expect("a bound port has an address")
            .port()
    }
}

pub fn topic(name: &str) -> TopicName {
    TopicName::new(name).expect("a valid topic name")
}

pub fn partition(topic_name: &str, partition_id: u32) -> TopicPartition {
    TopicPartition::new(topic(topic_name), PartitionId::new(partition_id))
}

pub fn replicated_topic(
    partition_count: u32,
    replication_factor: u32,
    min_in_sync_replicas: u32,
) -> TopicSettings {
    TopicSettings {
        partition_count: Some(partition_count),
        replication_factor: Some(replication_factor),
        min_in_sync_replicas: Some(min_in_sync_replicas),
        ..TopicSettings::default()
    }
}

/// Polls `attempt` until it yields a value, and fails the test when it never does.
pub async fn eventually<T, A, F>(expectation: &str, mut attempt: A) -> T
where
    A: FnMut() -> F,
    F: Future<Output = Option<T>>,
{
    let give_up_at = Instant::now() + PATIENCE;
    loop {
        if let Some(value) = attempt().await {
            return value;
        }
        assert!(
            Instant::now() < give_up_at,
            "Gave up waiting until {expectation}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Polls until a rebalance has left the consumer with `expected_partition_count` partitions.
pub async fn poll_until_assigned(consumer: &mut ConsumerClient, expected_partition_count: usize) {
    let give_up_at = Instant::now() + PATIENCE;
    while consumer.assigned_partitions().len() != expected_partition_count {
        assert!(
            Instant::now() < give_up_at,
            "Consumer still owns {:?} instead of {expected_partition_count} partitions",
            consumer.assigned_partitions()
        );
        let _ = consumer.poll().await;
    }
}

/// Polls until `expected_count` records arrived and returns their payloads in arrival order.
pub async fn consume_payloads(consumer: &mut ConsumerClient, expected_count: usize) -> Vec<String> {
    let give_up_at = Instant::now() + PATIENCE;
    let mut payloads = Vec::new();
    while payloads.len() < expected_count {
        assert!(
            Instant::now() < give_up_at,
            "Received only {} of {expected_count} records: {payloads:?}",
            payloads.len()
        );
        // A partition may be between leaders, so a failed poll is simply tried again.
        let Ok(fetched) = consumer.poll().await else {
            continue;
        };
        for batch in fetched {
            for record in batch.records {
                payloads.push(String::from_utf8_lossy(record.payload.bytes()).into_owned());
            }
        }
    }
    payloads
}
