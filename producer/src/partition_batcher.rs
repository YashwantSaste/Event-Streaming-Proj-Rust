use std::sync::Arc;

use client::client_error::ClientError;
use client::cluster_client::ClusterClient;
use common::models::identifiers::Offset;
use common::models::partition::TopicPartition;
use common::models::record::NewRecord;
use common::protocol::request::{ProduceRequest, RequestPayload};
use common::protocol::response::ResponsePayload;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, timeout_at};

use crate::producer_configuration::ProducerConfiguration;

pub(crate) struct PendingRecord {
    pub record: NewRecord,
    pub delivery: oneshot::Sender<Result<Offset, ClientError>>,
}

/// Sends one partition's records in batches, one batch at a time.
///
/// Keeping a single batch in flight is what preserves the order records were sent in. Records
/// that arrive while a batch is in flight form the next batch, so batching grows with load.
pub(crate) struct PartitionBatcher {
    partition: TopicPartition,
    cluster: Arc<ClusterClient>,
    configuration: ProducerConfiguration,
    pending_records: mpsc::Receiver<PendingRecord>,
}

impl PartitionBatcher {
    /// The batcher stops once the returned queue handle and all its clones are dropped.
    pub fn spawn(
        partition: TopicPartition,
        cluster: Arc<ClusterClient>,
        configuration: ProducerConfiguration,
    ) -> mpsc::Sender<PendingRecord> {
        let (queue, pending_records) = mpsc::channel(configuration.batch_max_records * 2);
        let batcher = Self {
            partition,
            cluster,
            configuration,
            pending_records,
        };
        tokio::spawn(batcher.deliver_batches());
        queue
    }

    async fn deliver_batches(mut self) {
        while let Some(first_record) = self.pending_records.recv().await {
            let batch = self.fill_batch(first_record).await;
            self.deliver(batch).await;
        }
    }

    async fn fill_batch(&mut self, first_record: PendingRecord) -> Vec<PendingRecord> {
        let linger_ends_at = Instant::now() + self.configuration.linger;
        let mut batch_bytes = first_record.record.size_in_bytes();
        let mut batch = vec![first_record];

        while batch.len() < self.configuration.batch_max_records
            && batch_bytes < self.configuration.batch_max_bytes
        {
            let next_record = match self.pending_records.try_recv() {
                Ok(already_queued) => Some(already_queued),
                Err(_) => timeout_at(linger_ends_at, self.pending_records.recv())
                    .await
                    .ok()
                    .flatten(),
            };
            let Some(next_record) = next_record else {
                break;
            };
            batch_bytes += next_record.record.size_in_bytes();
            batch.push(next_record);
        }

        batch
    }

    async fn deliver(&self, batch: Vec<PendingRecord>) {
        let (records, deliveries): (Vec<_>, Vec<_>) = batch
            .into_iter()
            .map(|pending| (pending.record, pending.delivery))
            .unzip();

        let base_offset = self.produce(records).await;
        for (position_in_batch, delivery) in (0_u64..).zip(deliveries) {
            let record_offset = base_offset
                .clone()
                .map(|base_offset| base_offset.advanced_by(position_in_batch));
            let _ = delivery.send(record_offset);
        }
    }

    async fn produce(&self, records: Vec<NewRecord>) -> Result<Offset, ClientError> {
        let replication_timeout = self.configuration.replication_timeout;
        let request = RequestPayload::Produce(ProduceRequest {
            partition: self.partition.clone(),
            records,
            acknowledgement: self.configuration.acknowledgement,
            replication_timeout_ms: u64::try_from(replication_timeout.as_millis())
                .unwrap_or(u64::MAX),
        });

        match self
            .cluster
            .send_to_partition_leader(&self.partition, request, replication_timeout)
            .await?
        {
            ResponsePayload::Produce(produced) => Ok(produced.base_offset),
            unexpected => Err(ClientError::unexpected_response(&unexpected)),
        }
    }
}
