use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use common::error::storage_error::StorageError;
use common::models::cluster::PartitionMetadata;
use common::models::identifiers::{BrokerId, LeaderEpoch, Offset};
use common::models::partition::TopicPartition;
use common::models::record::{Acknowledgement, NewRecord, Record};
use common::protocol::controller::InSyncReplicasChange;
use common::protocol::error_code::ErrorCode;
use common::protocol::operations::PartitionStatus;
use common::protocol::replication::{EpochEndOffset, ReplicaFetchRequest, ReplicaFetchResponse};
use common::protocol::response::{FetchResponse, ListOffsetsResponse};
use common::sync::PoisonTolerantMutex;
use tokio::sync::watch;

use crate::error::BrokerError;
use crate::storage::partition_log::{LogSettings, PartitionLog};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoleChange {
    Unchanged,
    BecameLeader,
    BecameFollower,
}

/// Where a follower continues copying the leader's log.
#[derive(Debug, Clone, Copy)]
pub struct FetchPosition {
    pub leader: BrokerId,
    pub leader_epoch: LeaderEpoch,
    pub fetch_offset: Offset,
    pub last_fetched_epoch: Option<LeaderEpoch>,
}

/// What the leader knows about one follower from the fetch requests it sends.
struct FollowerProgress {
    log_end_offset: Offset,
    last_caught_up_at: Instant,
    last_fetch_at: Instant,
    leader_log_end_at_last_fetch: Offset,
}

impl FollowerProgress {
    fn not_heard_from_yet() -> Self {
        Self {
            log_end_offset: Offset::zero(),
            last_caught_up_at: Instant::now(),
            last_fetch_at: Instant::now(),
            leader_log_end_at_last_fetch: Offset::new(u64::MAX),
        }
    }

    fn note_fetch(&mut self, fetch_offset: Offset, leader_log_end: Offset) {
        let now = Instant::now();
        if fetch_offset >= leader_log_end {
            self.last_caught_up_at = now;
        } else if fetch_offset >= self.leader_log_end_at_last_fetch {
            // The follower has everything the leader had at the previous fetch, so it was
            // caught up then. This keeps a healthy follower in sync under constant writes.
            self.last_caught_up_at = self.last_fetch_at;
        }
        self.log_end_offset = fetch_offset;
        self.last_fetch_at = now;
        self.leader_log_end_at_last_fetch = leader_log_end;
    }
}

struct LeaderState {
    replicas: Vec<BrokerId>,
    in_sync_replicas: Vec<BrokerId>,
    in_sync_replicas_version: u64,
    /// Followers this leader asked the controller to add to the in-sync replicas. The
    /// controller may count them as in sync before this leader hears of it, and could then
    /// elect one of them, so from the moment of asking they must hold a record before it commits.
    proposed_in_sync_additions: Vec<BrokerId>,
    /// Set while a change the controller accepted has not come back as metadata yet.
    change_accepted_for_version: Option<u64>,
    followers: HashMap<BrokerId, FollowerProgress>,
}

impl LeaderState {
    fn starting(metadata: &PartitionMetadata, leader: BrokerId) -> Self {
        Self {
            replicas: metadata.replicas.clone(),
            in_sync_replicas: metadata.in_sync_replicas.clone(),
            in_sync_replicas_version: metadata.in_sync_replicas_version,
            proposed_in_sync_additions: Vec::new(),
            change_accepted_for_version: None,
            followers: metadata
                .in_sync_replicas
                .iter()
                .filter(|replica| **replica != leader)
                .map(|follower| (*follower, FollowerProgress::not_heard_from_yet()))
                .collect(),
        }
    }

    fn adopt(&mut self, metadata: &PartitionMetadata) {
        let controller_decided = metadata.in_sync_replicas_version != self.in_sync_replicas_version;
        if controller_decided {
            // Whatever was proposed against the earlier version is now either in the
            // decision or refused for good.
            self.proposed_in_sync_additions.clear();
        }
        self.replicas = metadata.replicas.clone();
        self.in_sync_replicas = metadata.in_sync_replicas.clone();
        self.in_sync_replicas_version = metadata.in_sync_replicas_version;
        self.followers
            .retain(|follower, _| metadata.replicas.contains(follower));
    }

    fn replicas_required_to_commit(&self) -> impl Iterator<Item = &BrokerId> {
        self.in_sync_replicas
            .iter()
            .chain(&self.proposed_in_sync_additions)
    }

    fn awaits_accepted_change(&self) -> bool {
        self.change_accepted_for_version == Some(self.in_sync_replicas_version)
    }
}

enum ReplicaRole {
    AwaitingMetadata,
    Leader(LeaderState),
    Follower { leader: Option<BrokerId> },
}

struct ReplicaState {
    log: PartitionLog,
    role: ReplicaRole,
    leader_epoch: LeaderEpoch,
    min_in_sync_replicas: usize,
}

/// This broker's copy of one partition, acting as its leader or as a follower.
///
/// The leader accepts writes and lets consumers read up to the high watermark: the offset
/// below which every in-sync replica has the records, so they survive a leader change.
pub struct PartitionReplica {
    partition: TopicPartition,
    broker_id: BrokerId,
    state: Mutex<ReplicaState>,
    log_end_offset: watch::Sender<Offset>,
    high_watermark: watch::Sender<Offset>,
}

impl PartitionReplica {
    pub fn open(
        partition: TopicPartition,
        broker_id: BrokerId,
        log_directory: PathBuf,
        log_settings: LogSettings,
    ) -> Result<Self, StorageError> {
        let log = PartitionLog::open(log_directory, log_settings)?;
        let (log_end_offset, _) = watch::channel(log.log_end_offset());
        let (high_watermark, _) = watch::channel(Offset::zero());
        Ok(Self {
            partition,
            broker_id,
            state: Mutex::new(ReplicaState {
                log,
                role: ReplicaRole::AwaitingMetadata,
                leader_epoch: LeaderEpoch::default(),
                min_in_sync_replicas: 1,
            }),
            log_end_offset,
            high_watermark,
        })
    }

    pub fn partition(&self) -> &TopicPartition {
        &self.partition
    }

    pub fn status(&self) -> PartitionStatus {
        let state = self.state.acquire();
        PartitionStatus {
            partition: self.partition.clone(),
            is_leader: matches!(state.role, ReplicaRole::Leader(_)),
            leader_epoch: state.leader_epoch,
            log_end_offset: state.log.log_end_offset(),
            high_watermark: *self.high_watermark.borrow(),
            size_bytes: state.log.size_bytes(),
        }
    }

    /// Takes effect for the segments started from now on.
    pub fn set_segment_max_bytes(&self, segment_max_bytes: u64) {
        self.state
            .acquire()
            .log
            .set_segment_max_bytes(segment_max_bytes);
    }

    /// Takes the role the controller assigned to this replica.
    pub fn apply_metadata(
        &self,
        metadata: &PartitionMetadata,
        min_in_sync_replicas: u32,
    ) -> RoleChange {
        let mut guard = self.state.acquire();
        let state = &mut *guard;
        let is_same_epoch = !matches!(state.role, ReplicaRole::AwaitingMetadata)
            && state.leader_epoch == metadata.leader_epoch;
        state.leader_epoch = metadata.leader_epoch;
        state.min_in_sync_replicas = min_in_sync_replicas as usize;

        if metadata.leader == Some(self.broker_id) {
            let role_change = match &mut state.role {
                ReplicaRole::Leader(leader) if is_same_epoch => {
                    leader.adopt(metadata);
                    RoleChange::Unchanged
                }
                _ => {
                    state.role =
                        ReplicaRole::Leader(LeaderState::starting(metadata, self.broker_id));
                    RoleChange::BecameLeader
                }
            };
            self.advance_high_watermark(state);
            return role_change;
        }

        let follows_leader_already = is_same_epoch
            && matches!(state.role, ReplicaRole::Follower { leader } if leader == metadata.leader);
        if follows_leader_already {
            return RoleChange::Unchanged;
        }
        state.role = ReplicaRole::Follower {
            leader: metadata.leader,
        };
        RoleChange::BecameFollower
    }

    // ---- Leader ------------------------------------------------------------------------------------

    /// Appends the records and returns the offset of the first one, after waiting for the
    /// acknowledgement the producer asked for.
    pub async fn append_as_leader(
        &self,
        records: Vec<NewRecord>,
        acknowledgement: Acknowledgement,
        replication_timeout: Duration,
    ) -> Result<Offset, BrokerError> {
        let (base_offset, last_offset) = self.append_to_leader_log(records, acknowledgement)?;
        if acknowledgement == Acknowledgement::AllInSyncReplicas {
            self.wait_until_replicated(last_offset, replication_timeout)
                .await?;
        }
        Ok(base_offset)
    }

    /// Returns committed records from `offset`, waiting up to `max_wait` for some to arrive.
    pub async fn fetch_committed(
        &self,
        offset: Offset,
        max_records: usize,
        max_bytes: usize,
        max_wait: Duration,
    ) -> Result<FetchResponse, BrokerError> {
        let mut high_watermark_changes = self.high_watermark.subscribe();
        let wait_ends_at = tokio::time::Instant::now() + max_wait;
        loop {
            let fetched = self.read_committed(offset, max_records, max_bytes)?;
            let waited_long_enough = tokio::time::Instant::now() >= wait_ends_at;
            if !fetched.records.is_empty() || waited_long_enough {
                return Ok(fetched);
            }
            let _ = tokio::time::timeout_at(wait_ends_at, high_watermark_changes.changed()).await;
        }
    }

    pub fn committed_offset_range(&self) -> Result<ListOffsetsResponse, BrokerError> {
        let state = self.state.acquire();
        self.ensure_leader(&state)?;
        Ok(ListOffsetsResponse {
            earliest: Offset::zero(),
            latest: *self.high_watermark.borrow(),
        })
    }

    /// Serves a follower's fetch, which also tells the leader how far that follower has come.
    pub async fn serve_replica_fetch(
        &self,
        request: &ReplicaFetchRequest,
        max_wait: Duration,
    ) -> Result<ReplicaFetchResponse, BrokerError> {
        let mut log_end_changes = self.log_end_offset.subscribe();
        let wait_ends_at = tokio::time::Instant::now() + max_wait;
        loop {
            let response = self.read_for_follower(request)?;
            let has_news = !matches!(
                &response,
                ReplicaFetchResponse::Records { records, .. } if records.is_empty()
            );
            if has_news || tokio::time::Instant::now() >= wait_ends_at {
                return Ok(response);
            }
            let _ = tokio::time::timeout_at(wait_ends_at, log_end_changes.changed()).await;
        }
    }

    /// The in-sync replicas as they should be: without followers that fell behind for longer
    /// than `max_lag`, and with followers that caught up again. `None` when there is nothing
    /// to ask the controller for.
    pub fn in_sync_replicas_change(&self, max_lag: Duration) -> Option<InSyncReplicasChange> {
        let mut guard = self.state.acquire();
        let state = &mut *guard;
        let ReplicaRole::Leader(leader) = &mut state.role else {
            return None;
        };
        if leader.awaits_accepted_change() {
            return None;
        }
        let high_watermark = *self.high_watermark.borrow();

        let belongs_in_sync = |replica: &BrokerId| {
            if *replica == self.broker_id {
                return true;
            }
            let Some(progress) = leader.followers.get(replica) else {
                return false;
            };
            if leader.in_sync_replicas.contains(replica) {
                progress.last_caught_up_at.elapsed() <= max_lag
            } else {
                progress.log_end_offset >= high_watermark
                    && progress.last_fetch_at.elapsed() <= max_lag
            }
        };
        let in_sync_replicas: Vec<BrokerId> = leader
            .replicas
            .iter()
            .copied()
            .filter(belongs_in_sync)
            .collect();

        // An earlier proposal left unanswered must be settled even if nothing should change
        // any more: the controller confirming the current replicas is what cancels it.
        let settles_earlier_proposal = !leader.proposed_in_sync_additions.is_empty();
        if in_sync_replicas == leader.in_sync_replicas && !settles_earlier_proposal {
            return None;
        }

        for replica in &in_sync_replicas {
            let is_new_addition = !leader.in_sync_replicas.contains(replica)
                && !leader.proposed_in_sync_additions.contains(replica);
            if is_new_addition {
                leader.proposed_in_sync_additions.push(*replica);
            }
        }
        Some(InSyncReplicasChange {
            partition: self.partition.clone(),
            leader_epoch: state.leader_epoch,
            expected_version: leader.in_sync_replicas_version,
            in_sync_replicas,
        })
    }

    /// Stops this leader from asking again until the accepted change arrives as metadata.
    pub fn note_in_sync_replicas_change_accepted(&self, change: &InSyncReplicasChange) {
        if let ReplicaRole::Leader(leader) = &mut self.state.acquire().role {
            leader.change_accepted_for_version = Some(change.expected_version);
        }
    }

    fn append_to_leader_log(
        &self,
        records: Vec<NewRecord>,
        acknowledgement: Acknowledgement,
    ) -> Result<(Offset, Offset), BrokerError> {
        let Some(last_position) = records.len().checked_sub(1) else {
            return Err(BrokerError::new(
                ErrorCode::InvalidRequest,
                "A produce request must carry at least one record",
            ));
        };

        let mut guard = self.state.acquire();
        let state = &mut *guard;
        let in_sync_replica_count = self.ensure_leader(state)?.in_sync_replicas.len();
        let requires_min_in_sync = acknowledgement == Acknowledgement::AllInSyncReplicas;
        if requires_min_in_sync && in_sync_replica_count < state.min_in_sync_replicas {
            return Err(BrokerError::new(
                ErrorCode::NotEnoughInSyncReplicas,
                format!(
                    "Partition {} has {in_sync_replica_count} in-sync replicas but needs {}",
                    self.partition, state.min_in_sync_replicas
                ),
            ));
        }

        let base_offset = state.log.append_new(records, state.leader_epoch)?;
        self.log_end_offset.send_replace(state.log.log_end_offset());
        self.advance_high_watermark(state);
        Ok((base_offset, base_offset.advanced_by(last_position as u64)))
    }

    async fn wait_until_replicated(
        &self,
        offset: Offset,
        replication_timeout: Duration,
    ) -> Result<(), BrokerError> {
        let mut high_watermark = self.high_watermark.subscribe();
        let replicated = high_watermark.wait_for(|high_watermark| *high_watermark > offset);
        match tokio::time::timeout(replication_timeout, replicated).await {
            Ok(_) => Ok(()),
            Err(_) => Err(BrokerError::new(
                ErrorCode::RequestTimedOut,
                format!(
                    "Offset {offset} of {} was not replicated to all in-sync replicas in time",
                    self.partition
                ),
            )),
        }
    }

    fn read_committed(
        &self,
        offset: Offset,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<FetchResponse, BrokerError> {
        let mut guard = self.state.acquire();
        let state = &mut *guard;
        self.ensure_leader(state)?;
        if offset > state.log.log_end_offset() {
            return Err(BrokerError::new(
                ErrorCode::OffsetOutOfRange,
                format!(
                    "Offset {offset} is beyond the end of {} at {}",
                    self.partition,
                    state.log.log_end_offset()
                ),
            ));
        }

        let high_watermark = *self.high_watermark.borrow();
        Ok(FetchResponse {
            records: state
                .log
                .read(offset, high_watermark, max_records, max_bytes)?,
            high_watermark,
        })
    }

    fn read_for_follower(
        &self,
        request: &ReplicaFetchRequest,
    ) -> Result<ReplicaFetchResponse, BrokerError> {
        let mut guard = self.state.acquire();
        let state = &mut *guard;
        self.ensure_leader(state)?;
        if request.leader_epoch != state.leader_epoch {
            return Err(BrokerError::new(
                ErrorCode::FencedLeaderEpoch,
                format!(
                    "Follower {} fetches {} for leader epoch {} but the leader is at epoch {}",
                    request.replica_id, self.partition, request.leader_epoch, state.leader_epoch
                ),
            ));
        }
        if let Some(leader_log) = Self::divergence(&state.log, request) {
            return Ok(ReplicaFetchResponse::Diverged(leader_log));
        }

        let log_end_offset = state.log.log_end_offset();
        if let ReplicaRole::Leader(leader) = &mut state.role
            && leader.replicas.contains(&request.replica_id)
        {
            leader
                .followers
                .entry(request.replica_id)
                .or_insert_with(FollowerProgress::not_heard_from_yet)
                .note_fetch(request.fetch_offset, log_end_offset);
        }
        self.advance_high_watermark(state);

        Ok(ReplicaFetchResponse::Records {
            records: state.log.read(
                request.fetch_offset,
                log_end_offset,
                usize::MAX,
                request.max_bytes as usize,
            )?,
            high_watermark: *self.high_watermark.borrow(),
        })
    }

    /// The follower's log is a prefix of the leader's when the epoch of its last record ends,
    /// in the leader's log, at or after the follower's log end. Otherwise it reports where the
    /// logs can still agree.
    fn divergence(log: &PartitionLog, request: &ReplicaFetchRequest) -> Option<EpochEndOffset> {
        let Some(last_fetched_epoch) = request.last_fetched_epoch else {
            let follower_log_is_empty = request.fetch_offset == Offset::zero();
            return (!follower_log_is_empty).then(|| log.epoch_end_offset(LeaderEpoch::default()));
        };

        let leader_log = log.epoch_end_offset(last_fetched_epoch);
        let is_prefix_of_leader_log =
            leader_log.epoch == last_fetched_epoch && request.fetch_offset <= leader_log.end_offset;
        (!is_prefix_of_leader_log).then_some(leader_log)
    }

    fn advance_high_watermark(&self, state: &ReplicaState) {
        let ReplicaRole::Leader(leader) = &state.role else {
            return;
        };
        let log_end_offset = state.log.log_end_offset();
        let replicated_to_all_required = leader
            .replicas_required_to_commit()
            .map(|replica| {
                if *replica == self.broker_id {
                    log_end_offset
                } else {
                    leader
                        .followers
                        .get(replica)
                        .map_or(Offset::zero(), |follower| follower.log_end_offset)
                }
            })
            .min()
            .unwrap_or(log_end_offset)
            .min(log_end_offset);

        // The high watermark never moves back: what consumers were shown stays committed.
        self.high_watermark.send_if_modified(|high_watermark| {
            let advances = replicated_to_all_required > *high_watermark;
            if advances {
                *high_watermark = replicated_to_all_required;
            }
            advances
        });
    }

    fn ensure_leader<'a>(&self, state: &'a ReplicaState) -> Result<&'a LeaderState, BrokerError> {
        match &state.role {
            ReplicaRole::Leader(leader) => Ok(leader),
            _ => Err(BrokerError::new(
                ErrorCode::NotLeaderForPartition,
                format!(
                    "Broker {} is not the leader of {}",
                    self.broker_id, self.partition
                ),
            )),
        }
    }

    // ---- Follower ----------------------------------------------------------------------------------

    /// `None` while this replica leads, or follows a partition that currently has no leader.
    pub fn fetch_position(&self) -> Option<FetchPosition> {
        let state = self.state.acquire();
        let ReplicaRole::Follower {
            leader: Some(leader),
        } = state.role
        else {
            return None;
        };
        Some(FetchPosition {
            leader,
            leader_epoch: state.leader_epoch,
            fetch_offset: state.log.log_end_offset(),
            last_fetched_epoch: state.log.latest_epoch(),
        })
    }

    pub fn append_replicated(
        &self,
        fetched_in_epoch: LeaderEpoch,
        records: &[Record],
        leader_high_watermark: Offset,
    ) -> Result<(), StorageError> {
        let mut guard = self.state.acquire();
        let state = &mut *guard;
        if !Self::still_follows(state, fetched_in_epoch) {
            return Ok(());
        }

        state.log.append_replicated(records)?;
        let log_end_offset = state.log.log_end_offset();
        self.log_end_offset.send_replace(log_end_offset);
        self.high_watermark
            .send_replace(leader_high_watermark.min(log_end_offset));
        Ok(())
    }

    /// Removes the records the leader never had, as reported in its `Diverged` answer.
    pub fn truncate_to_leader_log(
        &self,
        fetched_in_epoch: LeaderEpoch,
        leader_log: EpochEndOffset,
    ) -> Result<(), StorageError> {
        let mut guard = self.state.acquire();
        let state = &mut *guard;
        if !Self::still_follows(state, fetched_in_epoch) {
            return Ok(());
        }

        let own_end_of_epoch = state.log.epoch_end_offset(leader_log.epoch).end_offset;
        let agreed_log_end = leader_log.end_offset.min(own_end_of_epoch);
        state.log.truncate_to(agreed_log_end)?;

        let log_end_offset = state.log.log_end_offset();
        self.log_end_offset.send_replace(log_end_offset);
        let high_watermark = *self.high_watermark.borrow();
        self.high_watermark
            .send_replace(high_watermark.min(log_end_offset));
        Ok(())
    }

    /// A fetch answered for an earlier leader epoch must not touch the log any more.
    fn still_follows(state: &ReplicaState, fetched_in_epoch: LeaderEpoch) -> bool {
        matches!(state.role, ReplicaRole::Follower { .. }) && state.leader_epoch == fetched_in_epoch
    }
}

#[cfg(test)]
mod tests {
    use common::models::record::RecordPayload;

    use super::*;
    use crate::storage::test_directory::TestDirectory;

    const BROKER_ONE: u32 = 1;
    const BROKER_TWO: u32 = 2;
    const EVERYTHING: usize = usize::MAX;

    fn replica(directory: &TestDirectory, broker_id: u32) -> PartitionReplica {
        let partition = TopicPartition::new("payments".parse().unwrap(), Default::default());
        let log_settings = LogSettings {
            segment_max_bytes: 1024,
            index_interval_bytes: 64,
            sync_on_append: false,
        };
        let log_directory = directory.path().join(format!("broker-{broker_id}"));
        PartitionReplica::open(
            partition,
            BrokerId::new(broker_id),
            log_directory,
            log_settings,
        )
        .unwrap()
    }

    fn led_by(leader: u32, leader_epoch: u32, in_sync_replicas: &[u32]) -> PartitionMetadata {
        let brokers = |ids: &[u32]| ids.iter().copied().map(BrokerId::new).collect();
        PartitionMetadata {
            replicas: brokers(&[BROKER_ONE, BROKER_TWO]),
            in_sync_replicas: brokers(in_sync_replicas),
            in_sync_replicas_version: 0,
            leader: Some(BrokerId::new(leader)),
            leader_epoch: LeaderEpoch::new(leader_epoch),
        }
    }

    fn records(payloads: &[&str]) -> Vec<NewRecord> {
        payloads
            .iter()
            .map(|payload| NewRecord::new(None, RecordPayload::new(*payload)))
            .collect()
    }

    async fn write(
        leader: &PartitionReplica,
        payloads: &[&str],
        acknowledgement: Acknowledgement,
    ) -> Result<Offset, BrokerError> {
        leader
            .append_as_leader(
                records(payloads),
                acknowledgement,
                Duration::from_millis(200),
            )
            .await
    }

    /// One round of what a `ReplicaFetcher` does, without the network in between.
    async fn fetch_once(
        follower: &PartitionReplica,
        leader: &PartitionReplica,
    ) -> Result<(), BrokerError> {
        let position = follower
            .fetch_position()
            .expect("the replica follows a leader");
        let request = ReplicaFetchRequest {
            partition: follower.partition().clone(),
            replica_id: follower.broker_id,
            leader_epoch: position.leader_epoch,
            fetch_offset: position.fetch_offset,
            last_fetched_epoch: position.last_fetched_epoch,
            max_bytes: u32::MAX,
            max_wait_ms: 0,
        };
        match leader.serve_replica_fetch(&request, Duration::ZERO).await? {
            ReplicaFetchResponse::Records {
                records,
                high_watermark,
            } => follower.append_replicated(position.leader_epoch, &records, high_watermark)?,
            ReplicaFetchResponse::Diverged(leader_log) => {
                follower.truncate_to_leader_log(position.leader_epoch, leader_log)?
            }
        }
        Ok(())
    }

    async fn committed_payloads(leader: &PartitionReplica) -> Vec<String> {
        leader
            .fetch_committed(Offset::zero(), EVERYTHING, EVERYTHING, Duration::ZERO)
            .await
            .unwrap()
            .records
            .iter()
            .map(|record| String::from_utf8_lossy(record.payload.bytes()).into_owned())
            .collect()
    }

    #[tokio::test]
    async fn a_record_is_committed_only_once_every_in_sync_replica_has_it() {
        let directory = TestDirectory::new("replica-commit");
        let (leader, follower) = (
            replica(&directory, BROKER_ONE),
            replica(&directory, BROKER_TWO),
        );
        let both_in_sync = led_by(BROKER_ONE, 0, &[BROKER_ONE, BROKER_TWO]);
        leader.apply_metadata(&both_in_sync, 2);
        follower.apply_metadata(&both_in_sync, 2);

        let unreplicated = write(&leader, &["first"], Acknowledgement::AllInSyncReplicas).await;
        assert_eq!(unreplicated.unwrap_err().code(), ErrorCode::RequestTimedOut);
        assert!(committed_payloads(&leader).await.is_empty());

        fetch_once(&follower, &leader).await.unwrap();
        fetch_once(&follower, &leader).await.unwrap();

        assert_eq!(committed_payloads(&leader).await, ["first"]);
    }

    #[tokio::test]
    async fn fully_acknowledged_writes_need_the_minimum_of_in_sync_replicas() {
        let directory = TestDirectory::new("replica-min-in-sync");
        let leader = replica(&directory, BROKER_ONE);
        leader.apply_metadata(&led_by(BROKER_ONE, 0, &[BROKER_ONE]), 2);

        let refused = write(&leader, &["needs two"], Acknowledgement::AllInSyncReplicas).await;
        let leader_only = write(&leader, &["needs one"], Acknowledgement::Leader).await;

        assert_eq!(
            refused.unwrap_err().code(),
            ErrorCode::NotEnoughInSyncReplicas
        );
        assert_eq!(leader_only.unwrap(), Offset::zero());
    }

    #[tokio::test]
    async fn a_former_leader_drops_the_records_its_successor_never_received() {
        let directory = TestDirectory::new("replica-divergence");
        let (broker_one, broker_two) = (
            replica(&directory, BROKER_ONE),
            replica(&directory, BROKER_TWO),
        );
        let first_epoch = led_by(BROKER_ONE, 0, &[BROKER_ONE, BROKER_TWO]);
        broker_one.apply_metadata(&first_epoch, 1);
        broker_two.apply_metadata(&first_epoch, 1);
        write(&broker_one, &["a", "b"], Acknowledgement::Leader)
            .await
            .unwrap();
        fetch_once(&broker_two, &broker_one).await.unwrap();
        write(&broker_one, &["never replicated"], Acknowledgement::Leader)
            .await
            .unwrap();

        let second_epoch = led_by(BROKER_TWO, 1, &[BROKER_TWO]);
        assert_eq!(
            broker_two.apply_metadata(&second_epoch, 1),
            RoleChange::BecameLeader
        );
        assert_eq!(
            broker_one.apply_metadata(&second_epoch, 1),
            RoleChange::BecameFollower
        );
        write(&broker_two, &["c"], Acknowledgement::Leader)
            .await
            .unwrap();

        fetch_once(&broker_one, &broker_two).await.unwrap();
        fetch_once(&broker_one, &broker_two).await.unwrap();

        let position = broker_one.fetch_position().unwrap();
        assert_eq!(position.fetch_offset, Offset::new(3));
        assert_eq!(position.last_fetched_epoch, Some(LeaderEpoch::new(1)));
        broker_one.apply_metadata(&led_by(BROKER_ONE, 2, &[BROKER_ONE]), 1);
        assert_eq!(committed_payloads(&broker_one).await, ["a", "b", "c"]);
    }

    #[tokio::test]
    async fn a_leader_ignores_followers_that_fetch_for_another_leader_epoch() {
        let directory = TestDirectory::new("replica-fencing");
        let (leader, follower) = (
            replica(&directory, BROKER_ONE),
            replica(&directory, BROKER_TWO),
        );
        leader.apply_metadata(&led_by(BROKER_ONE, 5, &[BROKER_ONE, BROKER_TWO]), 1);
        follower.apply_metadata(&led_by(BROKER_ONE, 4, &[BROKER_ONE, BROKER_TWO]), 1);

        let fenced = fetch_once(&follower, &leader).await;

        assert_eq!(fenced.unwrap_err().code(), ErrorCode::FencedLeaderEpoch);
    }

    #[tokio::test]
    async fn lagging_followers_leave_the_in_sync_replicas_and_return_once_caught_up() {
        let directory = TestDirectory::new("replica-in-sync");
        let (leader, follower) = (
            replica(&directory, BROKER_ONE),
            replica(&directory, BROKER_TWO),
        );
        let both_in_sync = led_by(BROKER_ONE, 0, &[BROKER_ONE, BROKER_TWO]);
        leader.apply_metadata(&both_in_sync, 1);
        follower.apply_metadata(&both_in_sync, 1);
        let max_lag = Duration::from_millis(50);
        write(&leader, &["a"], Acknowledgement::Leader)
            .await
            .unwrap();

        assert!(leader.in_sync_replicas_change(max_lag).is_none());
        tokio::time::sleep(max_lag * 2).await;
        let shrunk = leader.in_sync_replicas_change(max_lag).unwrap();
        assert_eq!(shrunk.in_sync_replicas, [BrokerId::new(BROKER_ONE)]);

        let controller_accepted_shrinking = PartitionMetadata {
            in_sync_replicas_version: shrunk.expected_version + 1,
            ..led_by(BROKER_ONE, 0, &[BROKER_ONE])
        };
        leader.apply_metadata(&controller_accepted_shrinking, 1);
        fetch_once(&follower, &leader).await.unwrap();
        fetch_once(&follower, &leader).await.unwrap();
        let expanded = leader.in_sync_replicas_change(max_lag).unwrap();
        assert_eq!(expanded.in_sync_replicas, both_in_sync.in_sync_replicas);
        assert_eq!(expanded.expected_version, shrunk.expected_version + 1);
    }

    #[tokio::test]
    async fn a_follower_proposed_as_in_sync_must_hold_a_record_before_it_commits() {
        let directory = TestDirectory::new("replica-proposed-in-sync");
        let (leader, follower) = (
            replica(&directory, BROKER_ONE),
            replica(&directory, BROKER_TWO),
        );
        let only_leader_in_sync = led_by(BROKER_ONE, 0, &[BROKER_ONE]);
        leader.apply_metadata(&only_leader_in_sync, 1);
        follower.apply_metadata(&only_leader_in_sync, 1);
        write(&leader, &["a"], Acknowledgement::AllInSyncReplicas)
            .await
            .unwrap();
        fetch_once(&follower, &leader).await.unwrap();
        fetch_once(&follower, &leader).await.unwrap();

        // The controller may accept this at any moment and later elect the follower.
        let proposal = leader.in_sync_replicas_change(Duration::from_secs(60));
        assert!(proposal.is_some());
        let without_follower = write(&leader, &["b"], Acknowledgement::AllInSyncReplicas).await;

        assert_eq!(
            without_follower.unwrap_err().code(),
            ErrorCode::RequestTimedOut
        );
        assert_eq!(committed_payloads(&leader).await, ["a"]);
        fetch_once(&follower, &leader).await.unwrap();
        fetch_once(&follower, &leader).await.unwrap();
        assert_eq!(committed_payloads(&leader).await, ["a", "b"]);
    }

    #[tokio::test]
    async fn an_unanswered_proposal_is_settled_before_the_leader_commits_alone_again() {
        let directory = TestDirectory::new("replica-unanswered-proposal");
        let (leader, follower) = (
            replica(&directory, BROKER_ONE),
            replica(&directory, BROKER_TWO),
        );
        let only_leader_in_sync = led_by(BROKER_ONE, 0, &[BROKER_ONE]);
        leader.apply_metadata(&only_leader_in_sync, 1);
        follower.apply_metadata(&only_leader_in_sync, 1);
        fetch_once(&follower, &leader).await.unwrap();
        let max_lag = Duration::from_millis(50);
        let unanswered = leader.in_sync_replicas_change(max_lag).unwrap();
        assert_eq!(unanswered.in_sync_replicas, only_leader_in_sync.replicas);

        // The follower stops fetching, so the leader no longer wants it in sync.
        tokio::time::sleep(max_lag * 2).await;
        let settling = leader.in_sync_replicas_change(max_lag).unwrap();
        assert_eq!(settling.in_sync_replicas, [BrokerId::new(BROKER_ONE)]);
        assert_eq!(settling.expected_version, unanswered.expected_version);
        let blocked = write(&leader, &["a"], Acknowledgement::AllInSyncReplicas).await;
        assert_eq!(blocked.unwrap_err().code(), ErrorCode::RequestTimedOut);

        let controller_confirmed = PartitionMetadata {
            in_sync_replicas_version: settling.expected_version + 1,
            ..only_leader_in_sync
        };
        leader.apply_metadata(&controller_confirmed, 1);

        assert_eq!(committed_payloads(&leader).await, ["a"]);
    }
}
