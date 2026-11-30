use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use client::client_error::{ClientError, ClientErrorKind};
use client::cluster_client::ClusterClient;
use common::models::identifiers::{Offset, PartitionId, TopicName};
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
        let record = (None, NewRecord::new(key, payload));
        let mut stored = self.send_batch(topic, vec![record]).await?;
        stored.pop().ok_or_else(Self::batcher_stopped)
    }

    /// Sends several records of one topic and returns where each was stored, in the same order.
    ///
    /// All records are queued before the first acknowledgement is awaited, so they travel in
    /// as few requests as possible and keep their order within a partition. A record without
    /// an explicit partition is placed by the partitioner.
    pub async fn send_batch(
        &self,
        topic: &TopicName,
        records: Vec<(Option<PartitionId>, NewRecord)>,
    ) -> Result<Vec<RecordMetadata>, ClientError> {
        let partition_count = self.cluster.partition_count(topic).await?;
        let mut queued = Vec::with_capacity(records.len());
        for (explicit_partition, record) in records {
            let partition_id = explicit_partition.unwrap_or_else(|| {
                self.partitioner
                    .partition_for(record.key.as_ref(), partition_count)
            });
            let partition = TopicPartition::new(topic.clone(), partition_id);
            queued.push(self.queue(partition, record).await?);
        }

        let mut stored = Vec::with_capacity(queued.len());
        for queued_record in queued {
            stored.push(queued_record.acknowledged().await?);
        }
        Ok(stored)
    }

    pub async fn send_to_partition(
        &self,
        partition: TopicPartition,
        record: NewRecord,
    ) -> Result<RecordMetadata, ClientError> {
        self.queue(partition, record).await?.acknowledged().await
    }

    async fn queue(
        &self,
        partition: TopicPartition,
        record: NewRecord,
    ) -> Result<QueuedRecord, ClientError> {
        let (delivery, delivered_offset) = oneshot::channel();
        self.batcher_for(&partition)
            .send(PendingRecord { record, delivery })
            .await
            .map_err(|_| Self::batcher_stopped())?;
        Ok(QueuedRecord {
            partition,
            delivered_offset,
        })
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

/// A record handed to its partition's batcher and not acknowledged yet.
struct QueuedRecord {
    partition: TopicPartition,
    delivered_offset: oneshot::Receiver<Result<Offset, ClientError>>,
}

impl QueuedRecord {
    async fn acknowledged(self) -> Result<RecordMetadata, ClientError> {
        let offset = self
            .delivered_offset
            .await
            .map_err(|_| ProducerClient::batcher_stopped())??;
        Ok(RecordMetadata {
            partition: self.partition,
            offset,
        })
    }
}
