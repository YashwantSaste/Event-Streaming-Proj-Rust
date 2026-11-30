use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use client::client_error::{ClientError, ClientErrorKind};
use client::cluster_client::ClusterClient;
use common::models::identifiers::{Offset, TopicName};
use common::models::partition::TopicPartition;
use common::models::record::{NewRecord, RecordKey, RecordPayload};
use common::sync::PoisonTolerantMutex;
use tokio::sync::{mpsc, oneshot};

use crate::partition_batcher::{PartitionBatcher, PendingRecord};
use crate::partitioner::Partitioner;
use crate::producer_configuration::ProducerConfiguration;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordMetadata {
    pub partition: TopicPartition,
    pub offset: Offset,
}

/// Safe to share between tasks: concurrent sends to one partition are batched together.
///
/// A send that fails with a retriable error is retried, so a record can be stored more than
/// once when the first attempt succeeded but its confirmation was lost.
pub struct ProducerClient {
    cluster: Arc<ClusterClient>,
    configuration: ProducerConfiguration,
    partitioner: Box<dyn Partitioner>,
    batchers: Mutex<HashMap<TopicPartition, mpsc::Sender<PendingRecord>>>,
}

impl ProducerClient {
    pub fn new(cluster: Arc<ClusterClient>, configuration: ProducerConfiguration) -> Self {
        let partitioner = configuration.partitioner.create_partitioner();
        Self::with_partitioner(cluster, configuration, partitioner)
    }

    pub fn with_partitioner(
        cluster: Arc<ClusterClient>,
        configuration: ProducerConfiguration,
        partitioner: Box<dyn Partitioner>,
    ) -> Self {
        Self {
            cluster,
            configuration,
            partitioner,
            batchers: Mutex::new(HashMap::new()),
        }
    }

    /// Lets the partitioner choose the partition from the record's key.
    pub async fn send(
        &self,
        topic: &TopicName,
        key: Option<RecordKey>,
        payload: RecordPayload,
    ) -> Result<RecordMetadata, ClientError> {
        let partition_count = self.cluster.partition_count(topic).await?;
        let partition_id = self
            .partitioner
            .partition_for(key.as_ref(), partition_count);
        let partition = TopicPartition::new(topic.clone(), partition_id);
        self.send_to_partition(partition, NewRecord::new(key, payload))
            .await
    }

    pub async fn send_to_partition(
        &self,
        partition: TopicPartition,
        record: NewRecord,
    ) -> Result<RecordMetadata, ClientError> {
        let (delivery, delivered_offset) = oneshot::channel();
        self.batcher_for(&partition)
            .send(PendingRecord { record, delivery })
            .await
            .map_err(|_| Self::batcher_stopped())?;

        let offset = delivered_offset
            .await
            .map_err(|_| Self::batcher_stopped())??;
        Ok(RecordMetadata { partition, offset })
    }

    fn batcher_for(&self, partition: &TopicPartition) -> mpsc::Sender<PendingRecord> {
        self.batchers
            .acquire()
            .entry(partition.clone())
            .or_insert_with(|| {
                PartitionBatcher::spawn(
                    partition.clone(),
                    Arc::clone(&self.cluster),
                    self.configuration.clone(),
                )
            })
            .clone()
    }

    fn batcher_stopped() -> ClientError {
        ClientError::new(
            ClientErrorKind::Network,
            "The producer stopped before the record was delivered",
        )
    }
}
