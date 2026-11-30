use std::fmt::Debug;
use std::sync::Arc;

use common::logging::log_level::LogLevel;
use common::models::identifiers::{BrokerId, TopicName};
use common::models::topic::TopicSettings;
use common::protocol::controller::{
    ControllerRequest, ControllerResponse, GroupDescription, TopicSettingsRequest,
};
use common::protocol::operations::{
    BrokerConfigurationView, BrokerStatus, LogLine, LogsRequest, OperationsRequest,
    OperationsResponse,
};
use common::protocol::response::MetadataResponse;

use crate::client_error::{ClientError, ClientErrorKind};
use crate::cluster_client::ClusterClient;

/// Everything an operator does to a cluster: manage topics, and inspect brokers and consumer groups.
pub struct AdminClient {
    cluster: Arc<ClusterClient>,
}

impl AdminClient {
    pub fn new(cluster: Arc<ClusterClient>) -> Self {
        Self { cluster }
    }

    pub async fn create_topic(
        &self,
        topic: TopicName,
        settings: TopicSettings,
    ) -> Result<TopicName, ClientError> {
        let request = ControllerRequest::CreateTopic(TopicSettingsRequest { topic, settings });
        match self.cluster.send_to_controller(request).await? {
            ControllerResponse::TopicCreated(topic) => Ok(topic),
            unexpected => Err(Self::unexpected(&unexpected)),
        }
    }

    /// Changes the settings that may change while a topic is in use: the minimum of in-sync
    /// replicas, unclean leader election and the segment size.
    pub async fn alter_topic(
        &self,
        topic: TopicName,
        settings: TopicSettings,
    ) -> Result<(), ClientError> {
        let request = ControllerRequest::AlterTopic(TopicSettingsRequest { topic, settings });
        self.cluster.send_to_controller(request).await.map(|_| ())
    }

    pub async fn describe_cluster(&self) -> Result<MetadataResponse, ClientError> {
        self.cluster.fetch_metadata().await
    }

    pub async fn list_topics(&self) -> Result<Vec<TopicName>, ClientError> {
        let cluster = self.describe_cluster().await?.cluster;
        Ok(cluster.topics.keys().cloned().collect())
    }

    pub async fn describe_groups(&self) -> Result<Vec<GroupDescription>, ClientError> {
        let request = ControllerRequest::DescribeGroups;
        match self.cluster.send_to_controller(request).await? {
            ControllerResponse::Groups(groups) => Ok(groups),
            unexpected => Err(Self::unexpected(&unexpected)),
        }
    }

    pub async fn broker_status(&self, broker_id: BrokerId) -> Result<BrokerStatus, ClientError> {
        match self.ask(broker_id, OperationsRequest::Status).await? {
            OperationsResponse::Status(status) => Ok(status),
            unexpected => Err(Self::unexpected(&unexpected)),
        }
    }

    /// The broker's most recent log lines after `after_sequence`, oldest first.
    pub async fn broker_logs(
        &self,
        broker_id: BrokerId,
        after_sequence: u64,
        max_lines: u32,
        minimum_level: LogLevel,
    ) -> Result<Vec<LogLine>, ClientError> {
        let request = OperationsRequest::Logs(LogsRequest {
            after_sequence,
            max_lines,
            minimum_level,
        });
        match self.ask(broker_id, request).await? {
            OperationsResponse::Logs(lines) => Ok(lines),
            unexpected => Err(Self::unexpected(&unexpected)),
        }
    }

    pub async fn broker_configuration(
        &self,
        broker_id: BrokerId,
    ) -> Result<BrokerConfigurationView, ClientError> {
        let request = OperationsRequest::ReadConfiguration;
        match self.ask(broker_id, request).await? {
            OperationsResponse::Configuration(configuration) => Ok(configuration),
            unexpected => Err(Self::unexpected(&unexpected)),
        }
    }

    /// Replaces the broker's configuration file. The broker validates the content first and
    /// applies it the next time it starts.
    pub async fn write_broker_configuration(
        &self,
        broker_id: BrokerId,
        content: String,
    ) -> Result<(), ClientError> {
        let request = OperationsRequest::WriteConfiguration { content };
        self.ask(broker_id, request).await.map(|_| ())
    }

    async fn ask(
        &self,
        broker_id: BrokerId,
        request: OperationsRequest,
    ) -> Result<OperationsResponse, ClientError> {
        self.cluster.ask_broker(broker_id, request).await
    }

    fn unexpected(response: &impl Debug) -> ClientError {
        ClientError::new(
            ClientErrorKind::UnexpectedResponse,
            format!("The cluster answered with an unexpected response: {response:?}"),
        )
    }
}
