use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use client::client_error::{ClientError, ClientErrorKind};
use client::cluster_client::ClusterClient;
use common::models::consumer_group::GroupMemberGeneration;
use common::models::identifiers::{GroupGeneration, Offset, TopicName};
use common::models::partition::{PartitionOffset, TopicPartition};
use common::models::record::Record;
use common::protocol::controller::{
    CommitOffsetsRequest, ControllerRequest, ControllerResponse, FetchCommittedOffsetsRequest,
};
use common::protocol::error_code::ErrorCode;
use common::protocol::request::{FetchRequest, ListOffsetsRequest, RequestPayload};
use common::protocol::response::ResponsePayload;
use tokio::task::JoinSet;

use crate::consumer_configuration::{ConsumerConfiguration, OffsetReset};
use crate::group_session::GroupSession;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchedRecords {
    pub partition: TopicPartition,
    pub records: Vec<Record>,
}

/// Reads records either as a member of a consumer group (`subscribe`) or from explicitly
/// chosen partitions (`assign`).
///
/// Delivery is at-least-once: commit only after the polled records were processed. During a
/// rebalance a partition can briefly be read by its old and its new owner; commits from the
/// old owner are rejected once the group has moved to a new generation.
pub struct ConsumerClient {
    cluster: Arc<ClusterClient>,
    configuration: ConsumerConfiguration,
    group_session: Option<GroupSession>,
    adopted_generation: Option<GroupGeneration>,
    assigned_partitions: Vec<TopicPartition>,
    /// The next offset to read from each partition, and therefore the offset a commit stores.
    positions: HashMap<TopicPartition, Offset>,
    last_automatic_commit: Instant,
}

impl ConsumerClient {
    pub fn new(cluster: Arc<ClusterClient>, configuration: ConsumerConfiguration) -> Self {
        Self {
            cluster,
            configuration,
            group_session: None,
            adopted_generation: None,
            assigned_partitions: Vec::new(),
            positions: HashMap::new(),
            last_automatic_commit: Instant::now(),
        }
    }

    /// Joins the configured group; the group decides which partitions of `topics` this consumer reads.
    pub async fn subscribe(&mut self, topics: Vec<TopicName>) -> Result<(), ClientError> {
        self.leave_group().await?;
        let group_session =
            GroupSession::join(Arc::clone(&self.cluster), &self.configuration, topics).await?;
        self.group_session = Some(group_session);
        self.adopt_latest_group_assignment();
        Ok(())
    }

    /// Reads exactly `partitions` without joining a group.
    pub async fn assign(&mut self, partitions: Vec<TopicPartition>) -> Result<(), ClientError> {
        self.leave_group().await?;
        self.positions
            .retain(|partition, _| partitions.contains(partition));
        self.assigned_partitions = partitions;
        Ok(())
    }

    pub fn seek(&mut self, partition: &TopicPartition, offset: Offset) {
        self.positions.insert(partition.clone(), offset);
    }

    pub fn assigned_partitions(&self) -> &[TopicPartition] {
        &self.assigned_partitions
    }

    /// Returns as soon as any assigned partition has records, or empty after `fetch_max_wait`.
    pub async fn poll(&mut self) -> Result<Vec<FetchedRecords>, ClientError> {
        self.adopt_latest_group_assignment();
        self.commit_automatically_when_due().await?;
        self.resolve_missing_positions().await?;

        if self.assigned_partitions.is_empty() {
            tokio::time::sleep(self.configuration.fetch_max_wait).await;
            return Ok(Vec::new());
        }

        let mut fetched = self.fetch_assigned_partitions(Duration::ZERO).await?;
        if fetched.is_empty() {
            fetched = self
                .fetch_assigned_partitions(self.configuration.fetch_max_wait)
                .await?;
        }

        for batch in &fetched {
            if let Some(last_record) = batch.records.last() {
                self.positions
                    .insert(batch.partition.clone(), last_record.offset.next());
            }
        }
        Ok(fetched)
    }

    /// Stores the current positions as the group's committed offsets.
    pub async fn commit(&mut self) -> Result<(), ClientError> {
        let offsets: Vec<PartitionOffset> = self
            .assigned_partitions
            .iter()
            .filter_map(|partition| {
                let position = self.positions.get(partition)?;
                Some(PartitionOffset::new(partition.clone(), *position))
            })
            .collect();
        if offsets.is_empty() {
            return Ok(());
        }

        let committed_by = self
            .group_session
            .as_ref()
            .zip(self.adopted_generation)
            .map(|(session, generation)| GroupMemberGeneration {
                member_id: session.member().member_id.clone(),
                generation,
            });
        let request = ControllerRequest::CommitOffsets(CommitOffsetsRequest {
            group_id: self.configuration.group_id.clone(),
            committed_by,
            offsets,
        });
        self.cluster.send_to_controller(request).await.map(|_| ())
    }

    /// Leaves the group so its other members take over this consumer's partitions right away.
    pub async fn close(mut self) -> Result<(), ClientError> {
        if self.configuration.auto_commit_interval.is_some() {
            self.commit().await?;
        }
        self.leave_group().await
    }

    async fn leave_group(&mut self) -> Result<(), ClientError> {
        self.adopted_generation = None;
        match self.group_session.take() {
            Some(group_session) => group_session.leave().await,
            None => Ok(()),
        }
    }

    fn adopt_latest_group_assignment(&mut self) {
        let Some(group_session) = &self.group_session else {
            return;
        };
        let membership = group_session.membership();
        if self.adopted_generation == Some(membership.generation) {
            return;
        }

        self.positions
            .retain(|partition, _| membership.assigned_partitions.contains(partition));
        self.assigned_partitions = membership.assigned_partitions;
        self.adopted_generation = Some(membership.generation);
    }

    async fn commit_automatically_when_due(&mut self) -> Result<(), ClientError> {
        let is_due = self
            .configuration
            .auto_commit_interval
            .is_some_and(|interval| self.last_automatic_commit.elapsed() >= interval);
        if is_due {
            self.commit().await?;
            self.last_automatic_commit = Instant::now();
        }
        Ok(())
    }

    async fn resolve_missing_positions(&mut self) -> Result<(), ClientError> {
        let without_position: Vec<TopicPartition> = self
            .assigned_partitions
            .iter()
            .filter(|partition| !self.positions.contains_key(partition))
            .cloned()
            .collect();
        if without_position.is_empty() {
            return Ok(());
        }

        let committed_offsets = self.committed_offsets(without_position.clone()).await?;
        for partition in without_position {
            let committed = committed_offsets
                .iter()
                .find(|committed| committed.partition == partition);
            let position = match committed {
                Some(committed) => committed.offset,
                None => self.reset_offset(&partition).await?,
            };
            self.positions.insert(partition, position);
        }
        Ok(())
    }

    async fn committed_offsets(
        &self,
        partitions: Vec<TopicPartition>,
    ) -> Result<Vec<PartitionOffset>, ClientError> {
        let request = ControllerRequest::FetchCommittedOffsets(FetchCommittedOffsetsRequest {
            group_id: self.configuration.group_id.clone(),
            partitions,
        });
        match self.cluster.send_to_controller(request).await? {
            ControllerResponse::CommittedOffsets(offsets) => Ok(offsets),
            unexpected => Err(ClientError::new(
                ClientErrorKind::UnexpectedResponse,
                format!("Controller answered an offset lookup with {unexpected:?}"),
            )),
        }
    }

    async fn reset_offset(&self, partition: &TopicPartition) -> Result<Offset, ClientError> {
        let request = RequestPayload::ListOffsets(ListOffsetsRequest {
            partition: partition.clone(),
        });
        match self
            .cluster
            .send_to_partition_leader(partition, request, Duration::ZERO)
            .await?
        {
            ResponsePayload::ListOffsets(offsets) => Ok(match self.configuration.offset_reset {
                OffsetReset::Earliest => offsets.earliest,
                OffsetReset::Latest => offsets.latest,
            }),
            unexpected => Err(ClientError::unexpected_response(&unexpected)),
        }
    }

    /// Fetches every assigned partition concurrently. With a `max_wait` the brokers hold the
    /// requests until records arrive, and the first partition to deliver ends the wait.
    async fn fetch_assigned_partitions(
        &mut self,
        max_wait: Duration,
    ) -> Result<Vec<FetchedRecords>, ClientError> {
        let mut fetches = JoinSet::new();
        for partition in &self.assigned_partitions {
            let Some(position) = self.positions.get(partition) else {
                continue;
            };
            let request = FetchRequest {
                partition: partition.clone(),
                offset: *position,
                max_records: self.configuration.fetch_max_records,
                max_bytes: self.configuration.fetch_max_bytes,
                max_wait_ms: u64::try_from(max_wait.as_millis()).unwrap_or(u64::MAX),
            };
            fetches.spawn(Self::fetch(Arc::clone(&self.cluster), request, max_wait));
        }

        let mut fetched = Vec::new();
        let mut positions_out_of_range = Vec::new();
        let mut reachable_partitions = 0;
        let mut last_failure = None;

        while let Some(Ok((partition, outcome))) = fetches.join_next().await {
            match outcome {
                Ok(records) => {
                    reachable_partitions += 1;
                    if !records.is_empty() {
                        fetched.push(FetchedRecords { partition, records });
                        if !max_wait.is_zero() {
                            break;
                        }
                    }
                }
                Err(error) if error.error_code() == Some(ErrorCode::OffsetOutOfRange) => {
                    positions_out_of_range.push(partition);
                }
                Err(error) => last_failure = Some(error),
            }
        }

        for partition in positions_out_of_range {
            let position = self.reset_offset(&partition).await?;
            self.positions.insert(partition, position);
            reachable_partitions += 1;
        }

        // One unavailable partition must not stop the consumer from reading the others.
        match last_failure {
            Some(failure) if reachable_partitions == 0 => Err(failure),
            _ => Ok(fetched),
        }
    }

    async fn fetch(
        cluster: Arc<ClusterClient>,
        request: FetchRequest,
        max_wait: Duration,
    ) -> (TopicPartition, Result<Vec<Record>, ClientError>) {
        let partition = request.partition.clone();
        let response = cluster
            .send_to_partition_leader(&partition, RequestPayload::Fetch(request), max_wait)
            .await;
        let records = response.and_then(|response| match response {
            ResponsePayload::Fetch(fetched) => Ok(fetched.records),
            unexpected => Err(ClientError::unexpected_response(&unexpected)),
        });
        (partition, records)
    }
}
