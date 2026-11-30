use std::fs::{File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::PathBuf;

use common::error::storage_error::StorageError;
use common::models::identifiers::{LogIndex, Term};
use common::protocol::consensus::LogEntry;
use common::serialization::CompactBinary;

use crate::storage::atomic_file::AtomicFile;
use crate::storage::checksummed_frame::ChecksummedFrame;

/// The durable sequence of consensus entries that follow the latest snapshot.
pub struct ReplicatedLog {
    path: PathBuf,
    entries: Vec<LogEntry>,
    entry_positions: Vec<u64>,
    file_bytes: u64,
    /// Everything up to and including this index lives in the snapshot instead of the log.
    snapshot_index: LogIndex,
    snapshot_term: Term,
}

impl ReplicatedLog {
    pub fn open(
        path: PathBuf,
        snapshot_index: LogIndex,
        snapshot_term: Term,
    ) -> Result<Self, StorageError> {
        let stored = AtomicFile::read_if_present(&path)?.unwrap_or_default();
        let (frames, intact_bytes) = ChecksummedFrame::intact_prefix(&stored);
        let stored_entries = frames
            .iter()
            .map(|(_, body)| CompactBinary::decode::<LogEntry>(body))
            .collect::<Result<Vec<_>, _>>()?;

        // A crash between saving a snapshot and compacting the log leaves entries the snapshot covers.
        let entries_after_snapshot: Vec<LogEntry> = stored_entries
            .iter()
            .filter(|entry| entry.index > snapshot_index)
            .cloned()
            .collect();
        let file_matches_log =
            intact_bytes == stored.len() && entries_after_snapshot.len() == stored_entries.len();

        let mut log = Self {
            path,
            entries: Vec::new(),
            entry_positions: Vec::new(),
            file_bytes: 0,
            snapshot_index,
            snapshot_term,
        };
        if file_matches_log {
            log.entry_positions = frames
                .iter()
                .map(|(position, _)| *position as u64)
                .collect();
            log.entries = entries_after_snapshot;
            log.file_bytes = intact_bytes as u64;
        } else {
            log.replace_entries(entries_after_snapshot)?;
        }
        Ok(log)
    }

    pub fn snapshot_index(&self) -> LogIndex {
        self.snapshot_index
    }

    pub fn last_index(&self) -> LogIndex {
        self.snapshot_index.advanced_by(self.entries.len() as u64)
    }

    pub fn last_term(&self) -> Term {
        self.entries
            .last()
            .map_or(self.snapshot_term, |entry| entry.term)
    }

    pub fn entry(&self, index: LogIndex) -> Option<&LogEntry> {
        self.entries.get(self.slot_of(index)?)
    }

    /// `None` when the entry is neither in the log nor the last one covered by the snapshot.
    pub fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == self.snapshot_index {
            Some(self.snapshot_term)
        } else {
            self.entry(index).map(|entry| entry.term)
        }
    }

    pub fn entries_from(&self, index: LogIndex, max_entries: usize) -> Vec<LogEntry> {
        let Some(first_slot) = self.slot_of(index) else {
            return Vec::new();
        };
        self.entries[first_slot..]
            .iter()
            .take(max_entries)
            .cloned()
            .collect()
    }

    /// The entries are on disk when this returns, which consensus relies on before answering.
    pub fn append(&mut self, entries: &[LogEntry]) -> Result<(), StorageError> {
        let (encoded, positions) = Self::encode(entries, self.file_bytes)?;
        let written = self.open_file().and_then(|mut file| {
            file.seek(SeekFrom::Start(self.file_bytes))?;
            file.write_all(&encoded)?;
            file.sync_data()
        });
        if let Err(error) = written {
            let _ = self.resize_file(self.file_bytes);
            return Err(self.failed("append to", error));
        }

        self.entries.extend_from_slice(entries);
        self.entry_positions.extend(positions);
        self.file_bytes += encoded.len() as u64;
        Ok(())
    }

    /// Removes the entry at `index` and everything after it.
    pub fn truncate_from(&mut self, index: LogIndex) -> Result<(), StorageError> {
        let Some(first_removed_slot) = self.slot_of(index) else {
            return Ok(());
        };
        let kept_bytes = self.entry_positions[first_removed_slot];
        self.resize_file(kept_bytes)
            .map_err(|error| self.failed("truncate", error))?;

        self.entries.truncate(first_removed_slot);
        self.entry_positions.truncate(first_removed_slot);
        self.file_bytes = kept_bytes;
        Ok(())
    }

    /// Drops the entries a snapshot taken at `index` now covers.
    pub fn compact_through(&mut self, index: LogIndex, term: Term) -> Result<(), StorageError> {
        let entries_after_snapshot = match self.slot_of(index) {
            Some(last_covered_slot) => self.entries.split_off(last_covered_slot + 1),
            None => Vec::new(),
        };
        self.restart_after_snapshot(index, term, entries_after_snapshot)
    }

    /// Discards the whole log in favour of a snapshot received from the leader.
    pub fn reset_to_snapshot(&mut self, index: LogIndex, term: Term) -> Result<(), StorageError> {
        self.restart_after_snapshot(index, term, Vec::new())
    }

    fn restart_after_snapshot(
        &mut self,
        index: LogIndex,
        term: Term,
        entries_after_snapshot: Vec<LogEntry>,
    ) -> Result<(), StorageError> {
        self.snapshot_index = index;
        self.snapshot_term = term;
        self.replace_entries(entries_after_snapshot)
    }

    fn replace_entries(&mut self, entries: Vec<LogEntry>) -> Result<(), StorageError> {
        let (encoded, positions) = Self::encode(&entries, 0)?;
        AtomicFile::write(&self.path, &encoded)?;
        self.entries = entries;
        self.entry_positions = positions;
        self.file_bytes = encoded.len() as u64;
        Ok(())
    }

    fn encode(
        entries: &[LogEntry],
        first_position: u64,
    ) -> Result<(Vec<u8>, Vec<u64>), StorageError> {
        let mut encoded = Vec::new();
        let mut positions = Vec::with_capacity(entries.len());
        for entry in entries {
            positions.push(first_position + encoded.len() as u64);
            ChecksummedFrame::append_to(&mut encoded, &CompactBinary::encode(entry)?)?;
        }
        Ok((encoded, positions))
    }

    fn slot_of(&self, index: LogIndex) -> Option<usize> {
        let entries_after_snapshot = index.value().checked_sub(self.snapshot_index.value())?;
        let slot = usize::try_from(entries_after_snapshot.checked_sub(1)?).ok()?;
        (slot < self.entries.len()).then_some(slot)
    }

    // The file is opened per operation: compaction replaces it, which an open handle would block on Windows.
    fn open_file(&self) -> std::io::Result<File> {
        OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(&self.path)
    }

    fn resize_file(&self, size_bytes: u64) -> std::io::Result<()> {
        let file = self.open_file()?;
        file.set_len(size_bytes)?;
        file.sync_data()
    }

    fn failed(&self, operation: &str, error: std::io::Error) -> StorageError {
        StorageError::with_cause(
            format!(
                "Failed to {operation} consensus log {}",
                self.path.display()
            ),
            error,
        )
    }
}
