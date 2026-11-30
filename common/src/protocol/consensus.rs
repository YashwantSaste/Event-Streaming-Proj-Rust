use serde::{Deserialize, Serialize};

use crate::models::identifiers::{BrokerId, LogIndex, Term};
use crate::models::record::byte_string;

byte_string!(ReplicatedCommand);
byte_string!(StateSnapshot);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogEntry {
    pub index: LogIndex,
    pub term: Term,
    /// `None` marks the start of a leader's term and changes no state.
    pub command: Option<ReplicatedCommand>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConsensusRequest {
    RequestVote {
        term: Term,
        candidate_id: BrokerId,
        last_log_index: LogIndex,
        last_log_term: Term,
    },
    AppendEntries {
        term: Term,
        leader_id: BrokerId,
        previous_log_index: LogIndex,
        previous_log_term: Term,
        entries: Vec<LogEntry>,
        leader_commit_index: LogIndex,
    },
    InstallSnapshot {
        term: Term,
        leader_id: BrokerId,
        last_included_index: LogIndex,
        last_included_term: Term,
        state: StateSnapshot,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConsensusResponse {
    Vote {
        term: Term,
        granted: bool,
    },
    Append {
        term: Term,
        success: bool,
        last_log_index: LogIndex,
    },
    SnapshotInstalled {
        term: Term,
    },
}
