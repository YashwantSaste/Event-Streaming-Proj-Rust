use std::collections::BTreeMap;
use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::time::Duration;

use common::models::cluster::BrokerAddress;
use common::models::identifiers::BrokerId;

#[derive(Debug, Clone)]
pub struct QuorumSettings {
    pub broker_id: BrokerId,
    /// The brokers whose votes elect the controller and commit metadata changes.
    pub voters: BTreeMap<BrokerId, BrokerAddress>,
    pub election_timeout_min: Duration,
    pub election_timeout_max: Duration,
    pub heartbeat_interval: Duration,
    pub proposal_timeout: Duration,
    /// How many applied entries accumulate before the log is replaced by a snapshot.
    pub snapshot_entry_threshold: u64,
    pub max_entries_per_append: usize,
}

impl QuorumSettings {
    pub fn is_voter(&self) -> bool {
        self.voters.contains_key(&self.broker_id)
    }

    pub fn majority_size(&self) -> usize {
        self.voters.len() / 2 + 1
    }

    pub fn is_majority(&self, voter_count: usize) -> bool {
        voter_count >= self.majority_size()
    }

    pub fn other_voters(&self) -> impl Iterator<Item = (BrokerId, &BrokerAddress)> {
        self.voters
            .iter()
            .filter(|(voter, _)| **voter != self.broker_id)
            .map(|(voter, address)| (*voter, address))
    }

    /// Different on every call, so that two voters rarely start competing elections.
    pub fn randomized_election_timeout(&self) -> Duration {
        let spread = self
            .election_timeout_max
            .saturating_sub(self.election_timeout_min);
        let spread_millis = u64::try_from(spread.as_millis()).unwrap_or(u64::MAX).max(1);
        let random = RandomState::new().build_hasher().finish();
        self.election_timeout_min + Duration::from_millis(random % spread_millis)
    }
}
