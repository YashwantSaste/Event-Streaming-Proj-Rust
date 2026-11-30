use std::sync::Arc;

use common::models::identifiers::TopicName;
use common::models::topic::TopicSettings;
use common::protocol::controller::{ControllerRequest, ControllerResponse, CreateTopicRequest};
use common::protocol::response::MetadataResponse;

use crate::client_error::{ClientError, ClientErrorKind};
use crate::cluster_client::ClusterClient;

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
        let request = ControllerRequest::CreateTopic(CreateTopicRequest { topic, settings });
        match self.cluster.send_to_controller(request).await? {
            ControllerResponse::TopicCreated(topic) => Ok(topic),
            unexpected => Err(ClientError::new(
                ClientErrorKind::UnexpectedResponse,
                format!("Controller answered topic creation with {unexpected:?}"),
            )),
        }
    }

    pub async fn describe_cluster(&self) -> Result<MetadataResponse, ClientError> {
        self.cluster.fetch_metadata().await
    }

    pub async fn list_topics(&self) -> Result<Vec<TopicName>, ClientError> {
        let cluster = self.describe_cluster().await?.cluster;
        Ok(cluster.topics.keys().cloned().collect())
    }
}
