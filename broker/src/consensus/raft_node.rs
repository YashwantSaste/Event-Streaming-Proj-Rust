use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::error::network_error::NetworkError;
use common::error::storage_error::StorageError;
use common::logging::logger::Logger;
use common::models::cluster::BrokerAddress;
use common::models::identifiers::{BrokerId, LogIndex, Term};
use common::network::background_tasks::BackgroundTasks;
use common::network::connection_pool::ConnectionPool;
use common::protocol::consensus::{
    ConsensusRequest, ConsensusResponse, LogEntry, ReplicatedCommand,
};
use common::protocol::error_code::ErrorCode;
use common::protocol::request::RequestPayload;
use common::protocol::response::ResponsePayload;
use common::sync::PoisonTolerantMutex;
use tokio::sync::{Notify, mpsc, oneshot, watch};

use crate::consensus::consensus_storage::{ConsensusStorage, HardState, StoredSnapshot};
use crate::consensus::quorum_settings::QuorumSettings;
use crate::consensus::replicated_log::ReplicatedLog;
use crate::consensus::replicated_state_machine::ReplicatedStateMachine;
use crate::error::BrokerError;

const FIRST_LOG_INDEX: LogIndex = LogIndex::new(1);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Leadership {
    pub term: Term,
    pub leader: Option<BrokerId>,
}

enum Role {
    Follower {
        leader: Option<BrokerId>,
    },
    Candidate {
        votes: BTreeSet<BrokerId>,
    },
    Leader {
        followers: HashMap<BrokerId, FollowerProgress>,
    },
}

struct FollowerProgress {
    next_index: LogIndex,
    match_index: LogIndex,
    awaits_response: bool,
    last_response_at: Instant,
}

impl FollowerProgress {
    fn starting_at(next_index: LogIndex) -> Self {
        Self {
            next_index,
            match_index: LogIndex::default(),
            awaits_response: false,
            last_response_at: Instant::now(),
        }
    }
}

type OutcomeSender<O> = oneshot::Sender<Result<O, BrokerError>>;

struct Proposal<O> {
    command: ReplicatedCommand,
    outcome: OutcomeSender<O>,
}

struct AppendDispatch {
    follower: BrokerId,
    address: BrokerAddress,
    request: ConsensusRequest,
    /// The follower's log matches the leader's up to here once it accepts the request.
    replicates_through: LogIndex,
}

struct ConsensusState<M: ReplicatedStateMachine> {
    hard_state: HardState,
    log: ReplicatedLog,
    storage: ConsensusStorage,
    state_machine: M,
    role: Role,
    commit_index: LogIndex,
    last_applied: LogIndex,
    election_deadline: Instant,
    awaiting_outcome: BTreeMap<LogIndex, OutcomeSender<M::Outcome>>,
}

impl<M: ReplicatedStateMachine> ConsensusState<M> {
    fn leads_term(&self, term: Term) -> bool {
        matches!(self.role, Role::Leader { .. }) && self.hard_state.current_term == term
    }
}

/// One member of the Raft quorum that keeps the cluster metadata consistent.
///
/// Voters elect a leader, the active controller, and a command is committed once a majority
/// of voters stored it. Observers receive the same log without voting, which is how every
/// broker learns the metadata.
pub struct RaftNode<M: ReplicatedStateMachine> {
    settings: QuorumSettings,
    state: Mutex<ConsensusState<M>>,
    peers: Arc<ConnectionPool>,
    proposals: mpsc::UnboundedSender<Proposal<M::Outcome>>,
    replication_needed: Notify,
    leadership: watch::Sender<Leadership>,
    state_is_current: watch::Sender<bool>,
    tasks: BackgroundTasks,
    logger: Arc<dyn Logger>,
}

impl<M: ReplicatedStateMachine> RaftNode<M> {
    pub fn start(
        settings: QuorumSettings,
        directory: PathBuf,
        mut state_machine: M,
        peers: Arc<ConnectionPool>,
        logger: Arc<dyn Logger>,
    ) -> Result<Arc<Self>, StorageError> {
        let storage = ConsensusStorage::open(directory)?;
        let hard_state = storage.load_hard_state()?;
        let (snapshot_index, snapshot_term) = match storage.load_snapshot()? {
            Some(snapshot) => {
                state_machine.restore(&snapshot.state)?;
                (snapshot.last_included_index, snapshot.last_included_term)
            }
            None => (LogIndex::default(), Term::default()),
        };
        let log = ReplicatedLog::open(storage.log_path(), snapshot_index, snapshot_term)?;

        let (proposals, queued_proposals) = mpsc::unbounded_channel();
        let (leadership, _) = watch::channel(Leadership {
            term: hard_state.current_term,
            leader: None,
        });
        let (state_is_current, _) = watch::channel(false);
        let election_deadline = Instant::now() + settings.randomized_election_timeout();

        let node = Arc::new(Self {
            settings,
            state: Mutex::new(ConsensusState {
                hard_state,
                log,
                storage,
                state_machine,
                role: Role::Follower { leader: None },
                commit_index: snapshot_index,
                last_applied: snapshot_index,
                election_deadline,
                awaiting_outcome: BTreeMap::new(),
            }),
            peers,
            proposals,
            replication_needed: Notify::new(),
            leadership,
            state_is_current,
            tasks: BackgroundTasks::new(),
            logger,
        });
        node.tasks.spawn(Arc::clone(&node).run_election_timer());
        node.tasks
            .spawn(Arc::clone(&node).run_proposal_intake(queued_proposals));
        Ok(node)
    }

    pub async fn shutdown(&self) {
        self.tasks.shutdown().await;
    }

    pub fn is_leader(&self) -> bool {
        self.current_leader() == Some(self.settings.broker_id)
    }

    pub fn current_leader(&self) -> Option<BrokerId> {
        self.leadership.borrow().leader
    }

    pub fn read_state<T>(&self, read: impl FnOnce(&M) -> T) -> T {
        read(&self.state.acquire().state_machine)
    }

    /// Turns true once this member has applied everything the quorum had committed when it
    /// last heard from the leader. Until then its state may predate its own restart.
    pub fn state_is_current(&self) -> watch::Receiver<bool> {
        self.state_is_current.subscribe()
    }

    /// Returns the command's outcome after a majority stored it and it was applied here.
    pub async fn propose(&self, command: ReplicatedCommand) -> Result<M::Outcome, BrokerError> {
        let (outcome, applied_outcome) = oneshot::channel();
        self.proposals
            .send(Proposal { command, outcome })
            .map_err(|_| Self::not_leader())?;

        match tokio::time::timeout(self.settings.proposal_timeout, applied_outcome).await {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(_)) => Err(Self::not_leader()),
            Err(_) => Err(BrokerError::new(
                ErrorCode::RequestTimedOut,
                "The controller quorum did not commit the change in time",
            )),
        }
    }

    pub fn handle(self: &Arc<Self>, request: ConsensusRequest) -> ConsensusResponse {
        match request {
            ConsensusRequest::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => self.handle_vote_request(term, candidate_id, last_log_index, last_log_term),
            ConsensusRequest::AppendEntries {
                term,
                leader_id,
                previous_log_index,
                previous_log_term,
                entries,
                leader_commit_index,
            } => self.handle_append_entries(
                term,
                leader_id,
                (previous_log_index, previous_log_term),
                &entries,
                leader_commit_index,
            ),
            ConsensusRequest::InstallSnapshot {
                term,
                leader_id,
                last_included_index,
                last_included_term,
                state,
            } => self.handle_install_snapshot(
                term,
                leader_id,
                StoredSnapshot {
                    last_included_index,
                    last_included_term,
                    state,
                },
            ),
        }
    }

    // ---- Elections -------------------------------------------------------------------------

    async fn run_election_timer(self: Arc<Self>) {
        let check_interval =
            (self.settings.election_timeout_min / 10).max(Duration::from_millis(5));
        loop {
            tokio::time::sleep(check_interval).await;
            self.start_election_when_leader_is_silent();
        }
    }

    fn start_election_when_leader_is_silent(self: &Arc<Self>) {
        let mut guard = self.state.acquire();
        let state = &mut *guard;
        let leader_is_silent = Instant::now() >= state.election_deadline;
        let already_leads = matches!(state.role, Role::Leader { .. });
        if already_leads || !leader_is_silent {
            return;
        }
        if !self.settings.is_voter() {
            // An observer cannot elect anyone, but it must stop pointing at a controller
            // that is gone, or it would keep sending its heartbeats there.
            let current_term = state.hard_state.current_term;
            self.step_down(state, current_term, None);
            return;
        }

        let campaign_term = state.hard_state.current_term.next();
        let campaigning = HardState {
            current_term: campaign_term,
            voted_for: Some(self.settings.broker_id),
        };
        state.election_deadline = self.next_election_deadline();
        if !self.persist_hard_state(state, campaigning) {
            return;
        }
        state.role = Role::Candidate {
            votes: BTreeSet::from([self.settings.broker_id]),
        };
        self.publish_leadership(state);

        if self.settings.is_majority(1) {
            self.become_leader(state);
            return;
        }

        let vote_request = ConsensusRequest::RequestVote {
            term: campaign_term,
            candidate_id: self.settings.broker_id,
            last_log_index: state.log.last_index(),
            last_log_term: state.log.last_term(),
        };
        for (voter, address) in self.settings.other_voters() {
            let campaign = Arc::clone(self).request_vote(
                voter,
                address.clone(),
                vote_request.clone(),
                campaign_term,
            );
            self.tasks.spawn(campaign);
        }
    }

    async fn request_vote(
        self: Arc<Self>,
        voter: BrokerId,
        address: BrokerAddress,
        vote_request: ConsensusRequest,
        campaign_term: Term,
    ) {
        let Ok(ConsensusResponse::Vote { term, granted }) =
            self.exchange(&address, vote_request).await
        else {
            return;
        };

        let mut guard = self.state.acquire();
        let state = &mut *guard;
        if term > state.hard_state.current_term {
            self.step_down(state, term, None);
            return;
        }
        if !granted || state.hard_state.current_term != campaign_term {
            return;
        }
        let Role::Candidate { votes } = &mut state.role else {
            return;
        };
        votes.insert(voter);
        if self.settings.is_majority(votes.len()) {
            self.become_leader(state);
        }
    }

    fn handle_vote_request(
        self: &Arc<Self>,
        term: Term,
        candidate_id: BrokerId,
        last_log_index: LogIndex,
        last_log_term: Term,
    ) -> ConsensusResponse {
        let mut guard = self.state.acquire();
        let state = &mut *guard;
        if term > state.hard_state.current_term {
            self.step_down(state, term, None);
        }

        let candidate_log_is_current =
            (last_log_term, last_log_index) >= (state.log.last_term(), state.log.last_index());
        let vote_is_available = state
            .hard_state
            .voted_for
            .is_none_or(|voted_for| voted_for == candidate_id);
        let mut granted = term == state.hard_state.current_term
            && vote_is_available
            && candidate_log_is_current
            && self.settings.voters.contains_key(&candidate_id);

        if granted {
            let voted = HardState {
                voted_for: Some(candidate_id),
                ..state.hard_state
            };
            granted = self.persist_hard_state(state, voted);
            state.election_deadline = self.next_election_deadline();
        }
        ConsensusResponse::Vote {
            term: state.hard_state.current_term,
            granted,
        }
    }

    fn become_leader(self: &Arc<Self>, state: &mut ConsensusState<M>) {
        let term = state.hard_state.current_term;
        // Committing an entry of the new term is what commits everything earlier leaders left behind.
        let term_start = LogEntry {
            index: state.log.last_index().next(),
            term,
            command: None,
        };
        if let Err(error) = state.log.append(&[term_start]) {
            self.logger
                .error(&format!("Cannot take over as controller: {error}"));
            return;
        }

        state.role = Role::Leader {
            followers: HashMap::new(),
        };
        self.logger
            .info(&format!("Became the active controller for term {term}"));
        self.publish_leadership(state);
        self.advance_commit_index(state);
        self.tasks.spawn(Arc::clone(self).run_log_replication(term));
    }

    fn step_down(&self, state: &mut ConsensusState<M>, term: Term, leader: Option<BrokerId>) {
        if term > state.hard_state.current_term {
            let newer_term = HardState {
                current_term: term,
                voted_for: None,
            };
            self.persist_hard_state(state, newer_term);
        }
        if matches!(state.role, Role::Leader { .. }) {
            self.logger.info("No longer the active controller");
        }

        state.role = Role::Follower { leader };
        state.election_deadline = self.next_election_deadline();
        for (_, outcome) in std::mem::take(&mut state.awaiting_outcome) {
            let _ = outcome.send(Err(Self::not_leader()));
        }
        self.publish_leadership(state);
    }

    // ---- Leader: replicating the log ----------------------------------------------------------

    async fn run_proposal_intake(
        self: Arc<Self>,
        mut queued_proposals: mpsc::UnboundedReceiver<Proposal<M::Outcome>>,
    ) {
        while let Some(first_proposal) = queued_proposals.recv().await {
            // Proposals that queued up meanwhile share one disk sync.
            let mut proposals = vec![first_proposal];
            while proposals.len() < self.settings.max_entries_per_append {
                match queued_proposals.try_recv() {
                    Ok(proposal) => proposals.push(proposal),
                    Err(_) => break,
                }
            }
            self.append_proposals(proposals);
        }
    }

    fn append_proposals(self: &Arc<Self>, proposals: Vec<Proposal<M::Outcome>>) {
        let mut guard = self.state.acquire();
        let state = &mut *guard;
        let reject_all = |proposals: Vec<Proposal<M::Outcome>>, error: BrokerError| {
            for proposal in proposals {
                let _ = proposal.outcome.send(Err(error.clone()));
            }
        };
        if !matches!(state.role, Role::Leader { .. }) {
            return reject_all(proposals, Self::not_leader());
        }

        let term = state.hard_state.current_term;
        let first_index = state.log.last_index().next();
        let entries: Vec<LogEntry> = proposals
            .iter()
            .zip(0_u64..)
            .map(|(proposal, position)| LogEntry {
                index: first_index.advanced_by(position),
                term,
                command: Some(proposal.command.clone()),
            })
            .collect();
        if let Err(error) = state.log.append(&entries) {
            return reject_all(proposals, error.into());
        }

        for (entry, proposal) in entries.iter().zip(proposals) {
            state.awaiting_outcome.insert(entry.index, proposal.outcome);
        }
        self.advance_commit_index(state);
        self.replication_needed.notify_one();
    }

    async fn run_log_replication(self: Arc<Self>, term: Term) {
        while let Some(dispatches) = self.prepare_append_round(term) {
            for dispatch in dispatches {
                self.tasks
                    .spawn(Arc::clone(&self).replicate_to_follower(dispatch, term));
            }
            tokio::select! {
                _ = self.replication_needed.notified() => {}
                _ = tokio::time::sleep(self.settings.heartbeat_interval) => {}
            }
        }
    }

    /// Builds the next request for every follower that is not still answering the previous one.
    /// Returns `None` once this member no longer leads `term`.
    fn prepare_append_round(&self, term: Term) -> Option<Vec<AppendDispatch>> {
        let mut guard = self.state.acquire();
        let state = &mut *guard;
        if !state.leads_term(term) {
            return None;
        }

        let mut members: BTreeMap<BrokerId, BrokerAddress> =
            state.state_machine.observers().into_iter().collect();
        members.extend(self.settings.voters.clone());
        members.remove(&self.settings.broker_id);

        let first_unsent_index = state.log.last_index().next();
        let Role::Leader { followers } = &mut state.role else {
            return None;
        };
        followers.retain(|follower, _| members.contains_key(follower));
        for follower in members.keys() {
            followers
                .entry(*follower)
                .or_insert_with(|| FollowerProgress::starting_at(first_unsent_index));
        }

        if !self.hears_from_majority(followers) {
            self.logger
                .warn("Lost contact with the majority of controller voters");
            self.step_down(state, term, None);
            return None;
        }

        let mut dispatches = Vec::new();
        for (follower, address) in members {
            let Some(progress) = followers.get_mut(&follower) else {
                continue;
            };
            if progress.awaits_response {
                continue;
            }
            let next_request = Self::next_append_request(
                &state.log,
                &state.storage,
                &self.settings,
                term,
                state.commit_index,
                progress.next_index,
            );
            match next_request {
                Ok((request, replicates_through)) => {
                    progress.awaits_response = true;
                    dispatches.push(AppendDispatch {
                        follower,
                        address,
                        request,
                        replicates_through,
                    });
                }
                Err(error) => self
                    .logger
                    .error(&format!("Cannot replicate to broker {follower}: {error}")),
            }
        }
        Some(dispatches)
    }

    fn next_append_request(
        log: &ReplicatedLog,
        storage: &ConsensusStorage,
        settings: &QuorumSettings,
        term: Term,
        leader_commit_index: LogIndex,
        next_index: LogIndex,
    ) -> Result<(ConsensusRequest, LogIndex), StorageError> {
        let leader_id = settings.broker_id;
        if next_index <= log.snapshot_index() {
            let snapshot = storage.load_snapshot()?.ok_or_else(|| {
                StorageError::new("The snapshot covering compacted entries is missing")
            })?;
            let replicates_through = snapshot.last_included_index;
            let request = ConsensusRequest::InstallSnapshot {
                term,
                leader_id,
                last_included_index: snapshot.last_included_index,
                last_included_term: snapshot.last_included_term,
                state: snapshot.state,
            };
            return Ok((request, replicates_through));
        }

        let previous_log_index = next_index.previous();
        let entries = log.entries_from(next_index, settings.max_entries_per_append);
        let replicates_through = previous_log_index.advanced_by(entries.len() as u64);
        let request = ConsensusRequest::AppendEntries {
            term,
            leader_id,
            previous_log_index,
            previous_log_term: log.term_at(previous_log_index).unwrap_or_default(),
            entries,
            leader_commit_index,
        };
        Ok((request, replicates_through))
    }

    async fn replicate_to_follower(self: Arc<Self>, dispatch: AppendDispatch, term: Term) {
        let response = self.exchange(&dispatch.address, dispatch.request).await;

        let mut guard = self.state.acquire();
        let state = &mut *guard;
        if !state.leads_term(term) {
            return;
        }
        let last_index = state.log.last_index();
        let Role::Leader { followers } = &mut state.role else {
            return;
        };
        let Some(progress) = followers.get_mut(&dispatch.follower) else {
            return;
        };
        progress.awaits_response = false;

        let (follower_term, accepted, follower_last_index) = match response {
            Ok(ConsensusResponse::Append {
                term,
                success,
                last_log_index,
            }) => (term, success, last_log_index),
            Ok(ConsensusResponse::SnapshotInstalled { term }) => {
                (term, true, dispatch.replicates_through)
            }
            Ok(ConsensusResponse::Vote { .. }) | Err(_) => return,
        };
        progress.last_response_at = Instant::now();
        if follower_term > term {
            self.step_down(state, follower_term, None);
            return;
        }

        if accepted {
            progress.match_index = progress.match_index.max(dispatch.replicates_through);
            progress.next_index = progress.match_index.next();
        } else {
            // Step back towards the point where both logs agree.
            progress.next_index = progress
                .next_index
                .previous()
                .min(follower_last_index.next())
                .max(FIRST_LOG_INDEX);
        }
        let follower_is_behind = progress.next_index <= last_index;

        self.advance_commit_index(state);
        if follower_is_behind {
            self.replication_needed.notify_one();
        }
    }

    /// A leader cut off from the majority stops acting as one instead of serving stale state.
    fn hears_from_majority(&self, followers: &HashMap<BrokerId, FollowerProgress>) -> bool {
        let responsive_voters = self
            .settings
            .other_voters()
            .filter_map(|(voter, _)| followers.get(&voter))
            .filter(|progress| {
                progress.last_response_at.elapsed() <= self.settings.election_timeout_max
            })
            .count();
        self.settings.is_majority(responsive_voters + 1)
    }

    fn advance_commit_index(&self, state: &mut ConsensusState<M>) {
        let Role::Leader { followers } = &state.role else {
            return;
        };
        let mut stored_through: Vec<LogIndex> = self
            .settings
            .voters
            .keys()
            .map(|voter| {
                if *voter == self.settings.broker_id {
                    state.log.last_index()
                } else {
                    followers
                        .get(voter)
                        .map_or(LogIndex::default(), |progress| progress.match_index)
                }
            })
            .collect();
        stored_through.sort_unstable_by(|left, right| right.cmp(left));
        let Some(majority_index) = stored_through
            .get(self.settings.majority_size() - 1)
            .copied()
        else {
            return;
        };

        // Only entries of the leader's own term are committed by counting copies (Raft §5.4.2).
        let is_from_current_term =
            state.log.term_at(majority_index) == Some(state.hard_state.current_term);
        if majority_index > state.commit_index && is_from_current_term {
            state.commit_index = majority_index;
            self.apply_committed_entries(state);
            self.mark_state_current();
            self.replication_needed.notify_one();
        }
    }

    // ---- Follower: accepting the leader's log --------------------------------------------------

    fn handle_append_entries(
        &self,
        term: Term,
        leader_id: BrokerId,
        (previous_log_index, previous_log_term): (LogIndex, Term),
        entries: &[LogEntry],
        leader_commit_index: LogIndex,
    ) -> ConsensusResponse {
        let mut guard = self.state.acquire();
        let state = &mut *guard;
        let answer = |state: &ConsensusState<M>, success: bool| ConsensusResponse::Append {
            term: state.hard_state.current_term,
            success,
            last_log_index: state.log.last_index(),
        };
        if term < state.hard_state.current_term {
            return answer(state, false);
        }
        self.follow(state, term, leader_id);

        let snapshot_index = state.log.snapshot_index();
        let logs_agree_before_entries = previous_log_index < snapshot_index
            || state.log.term_at(previous_log_index) == Some(previous_log_term);
        if !logs_agree_before_entries {
            return answer(state, false);
        }

        let first_missing = entries.iter().position(|entry| {
            entry.index > snapshot_index && state.log.term_at(entry.index) != Some(entry.term)
        });
        if let Some(first_missing) = first_missing {
            let missing_entries = &entries[first_missing..];
            if missing_entries[0].index <= state.commit_index {
                self.logger.error(&format!(
                    "Refusing to replace committed controller log entry {}",
                    missing_entries[0].index
                ));
                return answer(state, false);
            }
            let stored = state
                .log
                .truncate_from(missing_entries[0].index)
                .and_then(|_| state.log.append(missing_entries));
            if let Err(error) = stored {
                self.logger
                    .error(&format!("Cannot store controller log entries: {error}"));
                return answer(state, false);
            }
        }

        let last_replicated_index = previous_log_index.advanced_by(entries.len() as u64);
        let committed_here = leader_commit_index.min(last_replicated_index);
        if committed_here > state.commit_index {
            state.commit_index = committed_here;
            self.apply_committed_entries(state);
        }
        if state.last_applied >= leader_commit_index {
            self.mark_state_current();
        }
        answer(state, true)
    }

    fn handle_install_snapshot(
        &self,
        term: Term,
        leader_id: BrokerId,
        snapshot: StoredSnapshot,
    ) -> ConsensusResponse {
        let mut guard = self.state.acquire();
        let state = &mut *guard;
        if term >= state.hard_state.current_term {
            self.follow(state, term, leader_id);
            if snapshot.last_included_index > state.commit_index
                && let Err(error) = Self::install_snapshot(state, &snapshot)
            {
                self.logger
                    .error(&format!("Cannot install controller snapshot: {error}"));
            }
        }
        ConsensusResponse::SnapshotInstalled {
            term: state.hard_state.current_term,
        }
    }

    fn install_snapshot(
        state: &mut ConsensusState<M>,
        snapshot: &StoredSnapshot,
    ) -> Result<(), StorageError> {
        state.storage.save_snapshot(snapshot)?;
        state
            .log
            .reset_to_snapshot(snapshot.last_included_index, snapshot.last_included_term)?;
        state.state_machine.restore(&snapshot.state)?;
        state.commit_index = snapshot.last_included_index;
        state.last_applied = snapshot.last_included_index;
        Ok(())
    }

    fn follow(&self, state: &mut ConsensusState<M>, term: Term, leader_id: BrokerId) {
        let follows_leader_already = term == state.hard_state.current_term
            && matches!(state.role, Role::Follower { leader: Some(leader) } if leader == leader_id);
        if follows_leader_already {
            state.election_deadline = self.next_election_deadline();
        } else {
            self.step_down(state, term, Some(leader_id));
        }
    }

    // ---- Shared ------------------------------------------------------------------------------------

    fn apply_committed_entries(&self, state: &mut ConsensusState<M>) {
        while state.last_applied < state.commit_index {
            let index = state.last_applied.next();
            let Some(entry) = state.log.entry(index) else {
                self.logger.error(&format!(
                    "Committed controller log entry {index} is missing"
                ));
                return;
            };
            let outcome = entry
                .command
                .as_ref()
                .map(|command| state.state_machine.apply(command));
            state.last_applied = index;

            if let (Some(awaiting), Some(outcome)) =
                (state.awaiting_outcome.remove(&index), outcome)
            {
                let _ = awaiting.send(Ok(outcome));
            }
        }

        if let Err(error) = self.compact_log_when_due(state) {
            self.logger
                .error(&format!("Cannot snapshot the controller state: {error}"));
        }
    }

    fn compact_log_when_due(&self, state: &mut ConsensusState<M>) -> Result<(), StorageError> {
        let applied_since_snapshot = state.last_applied.entries_since(state.log.snapshot_index());
        if applied_since_snapshot < self.settings.snapshot_entry_threshold {
            return Ok(());
        }
        let Some(last_included_term) = state.log.term_at(state.last_applied) else {
            return Ok(());
        };

        state.storage.save_snapshot(&StoredSnapshot {
            last_included_index: state.last_applied,
            last_included_term,
            state: state.state_machine.snapshot()?,
        })?;
        state
            .log
            .compact_through(state.last_applied, last_included_term)
    }

    /// Returns whether the state is safely on disk; nothing may be promised to a peer otherwise.
    fn persist_hard_state(&self, state: &mut ConsensusState<M>, hard_state: HardState) -> bool {
        match state.storage.save_hard_state(&hard_state) {
            Ok(()) => {
                state.hard_state = hard_state;
                true
            }
            Err(error) => {
                self.logger.error(&format!(
                    "Cannot persist the controller term and vote: {error}"
                ));
                false
            }
        }
    }

    fn publish_leadership(&self, state: &ConsensusState<M>) {
        let current = Leadership {
            term: state.hard_state.current_term,
            leader: match &state.role {
                Role::Leader { .. } => Some(self.settings.broker_id),
                Role::Follower { leader } => *leader,
                Role::Candidate { .. } => None,
            },
        };
        self.leadership.send_if_modified(|published| {
            let changed = *published != current;
            *published = current;
            changed
        });
    }

    fn mark_state_current(&self) {
        self.state_is_current
            .send_if_modified(|is_current| !std::mem::replace(is_current, true));
    }

    fn next_election_deadline(&self) -> Instant {
        Instant::now() + self.settings.randomized_election_timeout()
    }

    async fn exchange(
        &self,
        address: &BrokerAddress,
        request: ConsensusRequest,
    ) -> Result<ConsensusResponse, NetworkError> {
        match self
            .peers
            .send(address, RequestPayload::Consensus(request))
            .await?
        {
            ResponsePayload::Consensus(response) => Ok(response),
            unexpected => Err(NetworkError::new(format!(
                "Broker {address} answered a consensus request with {unexpected:?}"
            ))),
        }
    }

    fn not_leader() -> BrokerError {
        BrokerError::new(
            ErrorCode::NotController,
            "This broker is not the active controller",
        )
    }
}

#[cfg(test)]
mod tests {
    use common::logging::console_logger::ConsoleLogger;
    use common::logging::log_level::LogLevel;
    use common::models::cluster::ClusterMetadata;
    use common::network::connection_settings::ConnectionSettings;
    use common::protocol::controller::BrokerRegistration;
    use common::protocol::protocol_registry::ProtocolRegistry;
    use common::protocol::serde_wire_protocol::BINARY_PROTOCOL_NAME;

    use super::*;
    use crate::controller::cluster_state_machine::ClusterStateMachine;
    use crate::controller::metadata_command::MetadataCommand;
    use crate::storage::test_directory::TestDirectory;

    type Node = Arc<RaftNode<ClusterStateMachine>>;

    const NEVER_CAMPAIGNS: Duration = Duration::from_secs(3600);
    const CAMPAIGNS_SOON: Duration = Duration::from_millis(40);

    fn broker(id: u32) -> BrokerId {
        BrokerId::new(id)
    }

    fn start(
        directory: &TestDirectory,
        broker_id: u32,
        voters: &[u32],
        election_timeout: Duration,
    ) -> Node {
        let settings = QuorumSettings {
            broker_id: broker(broker_id),
            voters: voters
                .iter()
                .map(|voter| (broker(*voter), BrokerAddress::new("127.0.0.1", 1)))
                .collect(),
            election_timeout_min: election_timeout,
            election_timeout_max: election_timeout * 2,
            heartbeat_interval: Duration::from_millis(10),
            proposal_timeout: Duration::from_secs(5),
            snapshot_entry_threshold: 1_000,
            max_entries_per_append: 16,
        };
        let connection_settings = ConnectionSettings {
            connect_timeout: Duration::from_millis(50),
            request_timeout: Duration::from_millis(50),
            max_frame_bytes: 1024,
        };
        let protocol = ProtocolRegistry::with_built_in_protocols()
            .resolve(BINARY_PROTOCOL_NAME)
            .unwrap();
        let (published_cluster, _) = watch::channel(Arc::new(ClusterMetadata::default()));

        RaftNode::start(
            settings,
            directory.path().join(format!("broker-{broker_id}")),
            ClusterStateMachine::new(published_cluster),
            Arc::new(ConnectionPool::new(protocol, connection_settings)),
            Arc::new(ConsoleLogger::new(LogLevel::Error, "test")),
        )
        .unwrap()
    }

    fn entries(indexes_and_terms: &[(u64, u64)]) -> Vec<LogEntry> {
        indexes_and_terms
            .iter()
            .map(|(index, term)| LogEntry {
                index: LogIndex::new(*index),
                term: Term::new(*term),
                command: None,
            })
            .collect()
    }

    /// Returns whether the follower accepted, and the last index of its log afterwards.
    fn append(
        node: &Node,
        term: u64,
        leader: u32,
        previous: (u64, u64),
        new_entries: &[(u64, u64)],
        leader_commit: u64,
    ) -> (bool, u64) {
        let request = ConsensusRequest::AppendEntries {
            term: Term::new(term),
            leader_id: broker(leader),
            previous_log_index: LogIndex::new(previous.0),
            previous_log_term: Term::new(previous.1),
            entries: entries(new_entries),
            leader_commit_index: LogIndex::new(leader_commit),
        };
        match node.handle(request) {
            ConsensusResponse::Append {
                success,
                last_log_index,
                ..
            } => (success, last_log_index.value()),
            unexpected => panic!("unexpected answer {unexpected:?}"),
        }
    }

    fn grants_vote(node: &Node, term: u64, candidate: u32, last_log: (u64, u64)) -> bool {
        let request = ConsensusRequest::RequestVote {
            term: Term::new(term),
            candidate_id: broker(candidate),
            last_log_index: LogIndex::new(last_log.0),
            last_log_term: Term::new(last_log.1),
        };
        matches!(
            node.handle(request),
            ConsensusResponse::Vote { granted: true, .. }
        )
    }

    #[tokio::test]
    async fn a_single_voter_elects_itself_and_applies_what_it_commits() {
        let directory = TestDirectory::new("raft-single-voter");
        let node = start(&directory, 1, &[1], CAMPAIGNS_SOON);
        let registration = BrokerRegistration {
            broker_id: broker(1),
            address: BrokerAddress::new("127.0.0.1", 9092),
        };
        let command = MetadataCommand::RegisterBroker(registration)
            .to_replicated()
            .unwrap();

        let mut attempts = 0;
        let outcome = loop {
            match node.propose(command.clone()).await {
                Err(error) if error.code() == ErrorCode::NotController && attempts < 100 => {
                    attempts += 1;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                outcome => break outcome,
            }
        };

        assert!(outcome.unwrap().is_ok());
        assert!(node.is_leader());
        assert!(node.read_state(|state| state.cluster().is_broker_alive(broker(1))));
        node.shutdown().await;
    }

    #[tokio::test]
    async fn a_voter_gives_one_vote_per_term_and_none_to_a_candidate_with_an_older_log() {
        let directory = TestDirectory::new("raft-votes");
        let node = start(&directory, 1, &[1, 2, 3], NEVER_CAMPAIGNS);

        let first_candidate = grants_vote(&node, 5, 2, (0, 0));
        let second_candidate_in_same_term = grants_vote(&node, 5, 3, (0, 0));
        append(&node, 5, 2, (0, 0), &[(1, 5)], 0);
        let candidate_missing_an_entry = grants_vote(&node, 6, 3, (0, 0));
        let candidate_with_the_entry = grants_vote(&node, 6, 2, (1, 5));
        let outsider = grants_vote(&node, 7, 9, (1, 5));

        assert!(first_candidate);
        assert!(!second_candidate_in_same_term);
        assert!(!candidate_missing_an_entry);
        assert!(candidate_with_the_entry);
        assert!(!outsider);
        node.shutdown().await;
    }

    #[tokio::test]
    async fn a_vote_is_remembered_across_a_restart() {
        let directory = TestDirectory::new("raft-vote-persistence");
        let node = start(&directory, 1, &[1, 2, 3], NEVER_CAMPAIGNS);
        assert!(grants_vote(&node, 5, 2, (0, 0)));
        node.shutdown().await;
        drop(node);

        let restarted = start(&directory, 1, &[1, 2, 3], NEVER_CAMPAIGNS);

        assert!(!grants_vote(&restarted, 5, 3, (0, 0)));
        assert!(grants_vote(&restarted, 5, 2, (0, 0)));
        restarted.shutdown().await;
    }

    #[tokio::test]
    async fn a_follower_replaces_uncommitted_entries_but_never_committed_ones() {
        let directory = TestDirectory::new("raft-conflicts");
        let node = start(&directory, 1, &[1, 2, 3], NEVER_CAMPAIGNS);

        let from_first_leader = append(&node, 1, 2, (0, 0), &[(1, 1), (2, 1), (3, 1)], 1);
        let gap_in_the_log = append(&node, 1, 2, (7, 1), &[(8, 1)], 1);
        let from_second_leader = append(&node, 2, 3, (1, 1), &[(2, 2)], 1);
        let based_on_replaced_entry = append(&node, 2, 3, (2, 1), &[(3, 2)], 1);
        let rewriting_committed_entry = append(&node, 3, 2, (0, 0), &[(1, 3)], 1);
        let stale_leader = append(&node, 1, 2, (2, 2), &[(3, 1)], 1);

        assert_eq!(from_first_leader, (true, 3));
        assert_eq!(gap_in_the_log, (false, 3));
        assert_eq!(from_second_leader, (true, 2));
        assert_eq!(based_on_replaced_entry, (false, 2));
        assert_eq!(rewriting_committed_entry, (false, 2));
        assert_eq!(stale_leader, (false, 2));
        node.shutdown().await;
    }

    #[tokio::test]
    async fn an_observer_forgets_a_controller_that_went_silent() {
        let directory = TestDirectory::new("raft-observer");
        let observer = start(&directory, 4, &[1, 2, 3], CAMPAIGNS_SOON);

        append(&observer, 1, 2, (0, 0), &[], 0);
        let controller_while_heard = observer.current_leader();
        tokio::time::sleep(CAMPAIGNS_SOON * 5).await;

        assert_eq!(controller_while_heard, Some(broker(2)));
        assert_eq!(observer.current_leader(), None);
        assert!(!observer.is_leader());
        observer.shutdown().await;
    }
}
