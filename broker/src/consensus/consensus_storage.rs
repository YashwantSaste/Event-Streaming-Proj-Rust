use std::fs;
use std::path::PathBuf;

use common::error::storage_error::StorageError;
use common::models::identifiers::{BrokerId, LogIndex, Term};
use common::protocol::consensus::StateSnapshot;
use common::serialization::CompactBinary;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::storage::atomic_file::AtomicFile;

const HARD_STATE_FILE: &str = "hard-state";
const SNAPSHOT_FILE: &str = "snapshot";
const LOG_FILE: &str = "entries.log";

/// What a member must remember across restarts to never vote twice in one term.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HardState {
    pub current_term: Term,
    pub voted_for: Option<BrokerId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredSnapshot {
    pub last_included_index: LogIndex,
    pub last_included_term: Term,
    pub state: StateSnapshot,
}

pub struct ConsensusStorage {
    directory: PathBuf,
}

impl ConsensusStorage {
    pub fn open(directory: PathBuf) -> Result<Self, StorageError> {
        fs::create_dir_all(&directory).map_err(|error| {
            StorageError::with_cause(format!("Failed to create {}", directory.display()), error)
        })?;
        Ok(Self { directory })
    }

    pub fn log_path(&self) -> PathBuf {
        self.directory.join(LOG_FILE)
    }

    pub fn load_hard_state(&self) -> Result<HardState, StorageError> {
        Ok(self.load(HARD_STATE_FILE)?.unwrap_or_default())
    }

    pub fn save_hard_state(&self, hard_state: &HardState) -> Result<(), StorageError> {
        self.save(HARD_STATE_FILE, hard_state)
    }

    pub fn load_snapshot(&self) -> Result<Option<StoredSnapshot>, StorageError> {
        self.load(SNAPSHOT_FILE)
    }

    pub fn save_snapshot(&self, snapshot: &StoredSnapshot) -> Result<(), StorageError> {
        self.save(SNAPSHOT_FILE, snapshot)
    }

    fn load<T: DeserializeOwned>(&self, file_name: &str) -> Result<Option<T>, StorageError> {
        AtomicFile::read_if_present(&self.directory.join(file_name))?
            .map(|stored| CompactBinary::decode(&stored).map_err(StorageError::from))
            .transpose()
    }

    fn save<T: Serialize>(&self, file_name: &str, value: &T) -> Result<(), StorageError> {
        AtomicFile::write(
            &self.directory.join(file_name),
            &CompactBinary::encode(value)?,
        )
    }
}
