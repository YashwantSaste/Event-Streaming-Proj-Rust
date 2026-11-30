use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use client::cluster_client::ClusterClient;
use common::configuration::configuration::Configuration;
use common::models::identifiers::{ConsumerGroupId, TopicName};
use common::sync::PoisonTolerantMutex;
use consumer::consumer_client::ConsumerClient;
use consumer::consumer_configuration::ConsumerConfiguration;
use serde::Deserialize;

use crate::api_error::ApiError;

const CONSUMER_ID_BYTES: usize = 8;
const IDLE_CHECK_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Debug, Deserialize)]
pub struct NewConsumer {
    pub group_id: ConsumerGroupId,
    pub topics: Vec<TopicName>,
    /// `earliest` or `latest`; the gateway's configured default applies when left out.
    pub auto_offset_reset: Option<String>,
}

/// A group consumer that lives in the gateway on behalf of an HTTP client.
pub struct ConsumerSession {
    /// `None` once the consumer was closed, which a request still holding the session must see.
    consumer: tokio::sync::Mutex<Option<ConsumerClient>>,
    last_used: Mutex<Instant>,
}

impl ConsumerSession {
    /// Runs one operation at a time on the consumer, as a consumer is not meant to be shared.
    pub async fn with_consumer<T, O>(&self, operation: O) -> Result<T, ApiError>
    where
        O: AsyncFnOnce(&mut ConsumerClient) -> Result<T, ApiError>,
    {
        let mut consumer = self.consumer.lock().await;
        let consumer = consumer.as_mut().ok_or_else(ConsumerSessions::unknown)?;
        *self.last_used.acquire() = Instant::now();
        operation(consumer).await
    }

    async fn close(&self) -> Result<(), ApiError> {
        match self.consumer.lock().await.take() {
            Some(consumer) => Ok(consumer.close().await?),
            None => Ok(()),
        }
    }
}

/// HTTP has no connection to tie a consumer to, so consumers are kept here by id and closed
/// when their client stops calling, which returns their partitions to the group.
pub struct ConsumerSessions {
    cluster: Arc<ClusterClient>,
    settings: Configuration,
    idle_timeout: Duration,
    open_sessions: Mutex<HashMap<String, Arc<ConsumerSession>>>,
}

impl ConsumerSessions {
    pub fn new(
        cluster: Arc<ClusterClient>,
        settings: Configuration,
        idle_timeout: Duration,
    ) -> Self {
        Self {
            cluster,
            settings,
            idle_timeout,
            open_sessions: Mutex::new(HashMap::new()),
        }
    }

    /// Joins the group and returns the id under which the consumer is reached from now on.
    pub async fn open(&self, new_consumer: NewConsumer) -> Result<String, ApiError> {
        let mut settings = self.settings.clone();
        settings.insert("consumer.group_id", new_consumer.group_id.as_str());
        if let Some(offset_reset) = new_consumer.auto_offset_reset {
            settings.insert("consumer.auto_offset_reset", offset_reset);
        }
        let configuration = ConsumerConfiguration::from_configuration(&settings)?;

        let mut consumer = ConsumerClient::new(Arc::clone(&self.cluster), configuration);
        consumer.subscribe(new_consumer.topics).await?;

        let consumer_id = Self::random_consumer_id()?;
        let session = Arc::new(ConsumerSession {
            consumer: tokio::sync::Mutex::new(Some(consumer)),
            last_used: Mutex::new(Instant::now()),
        });
        self.open_sessions
            .acquire()
            .insert(consumer_id.clone(), session);
        Ok(consumer_id)
    }

    pub fn session(&self, consumer_id: &str) -> Result<Arc<ConsumerSession>, ApiError> {
        self.open_sessions
            .acquire()
            .get(consumer_id)
            .cloned()
            .ok_or_else(Self::unknown)
    }

    pub async fn close(&self, consumer_id: &str) -> Result<(), ApiError> {
        let session = self
            .open_sessions
            .acquire()
            .remove(consumer_id)
            .ok_or_else(Self::unknown)?;
        session.close().await
    }

    pub async fn run_idle_expiry(self: Arc<Self>) {
        loop {
            tokio::time::sleep(IDLE_CHECK_INTERVAL).await;
            for consumer_id in self.idle_consumer_ids() {
                let _ = self.close(&consumer_id).await;
            }
        }
    }

    fn idle_consumer_ids(&self) -> Vec<String> {
        self.open_sessions
            .acquire()
            .iter()
            .filter(|(_, session)| session.last_used.acquire().elapsed() > self.idle_timeout)
            .map(|(consumer_id, _)| consumer_id.clone())
            .collect()
    }

    fn random_consumer_id() -> Result<String, ApiError> {
        let mut random = [0_u8; CONSUMER_ID_BYTES];
        getrandom::getrandom(&mut random).map_err(|error| {
            ApiError::new(
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                "Internal",
                format!("No randomness available for a consumer id: {error}"),
            )
        })?;
        Ok(random.iter().map(|byte| format!("{byte:02x}")).collect())
    }

    fn unknown() -> ApiError {
        ApiError::not_found("No such consumer; it was closed or has been idle for too long")
    }
}
