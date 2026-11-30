use std::fs;
use std::path::PathBuf;

use common::error::storage_error::StorageError;
use common::models::identifiers::{LeaderEpoch, Offset};
use common::models::record::{NewRecord, Record};
use common::protocol::replication::EpochEndOffset;

use crate::storage::leader_epoch_history::LeaderEpochHistory;
use crate::storage::segment::{ReadBudget, ReadProgress, Segment};

#[derive(Debug, Clone)]
pub struct LogSettings {
    pub segment_max_bytes: u64,
    pub index_interval_bytes: u64,
    /// Forces every append to disk before it is acknowledged, trading throughput for durability.
    pub sync_on_append: bool,
}

/// The ordered records of one partition replica, split into segment files.
pub struct PartitionLog {
    directory: PathBuf,
    settings: LogSettings,
    /// Never empty and ordered by base offset; the last segment is the one being written.
    segments: Vec<Segment>,
    epochs: LeaderEpochHistory,
}

impl PartitionLog {
    pub fn open(directory: PathBuf, settings: LogSettings) -> Result<Self, StorageError> {
        let unreadable = |error| {
            StorageError::with_cause(format!("Failed to open log {}", directory.display()), error)
        };
        fs::create_dir_all(&directory).map_err(unreadable)?;

        let mut base_offsets: Vec<Offset> = fs::read_dir(&directory)
            .map_err(unreadable)?
            .filter_map(|entry| Segment::base_offset_of(&entry.ok()?.path()))
            .collect();
        base_offsets.sort_unstable();

        let mut epochs = LeaderEpochHistory::default();
        let mut segments: Vec<Segment> = Vec::with_capacity(base_offsets.len());
        for base_offset in base_offsets {
            if segments
                .last()
                .is_some_and(|previous| previous.next_offset() != base_offset)
            {
                return Err(StorageError::new(format!(
                    "Log {} has a gap before offset {base_offset}",
                    directory.display()
                )));
            }
            let index_interval_bytes = settings.index_interval_bytes;
            let segment =
                Segment::recover(&directory, base_offset, index_interval_bytes, &mut epochs)?;
            segments.push(segment);
        }
        if segments.is_empty() {
            let first_segment =
                Segment::create(&directory, Offset::zero(), settings.index_interval_bytes)?;
            segments.push(first_segment);
        }

        Ok(Self {
            directory,
            settings,
            segments,
            epochs,
        })
    }

    pub fn log_end_offset(&self) -> Offset {
        self.active_segment().next_offset()
    }

    pub fn size_bytes(&self) -> u64 {
        self.segments.iter().map(Segment::size_bytes).sum()
    }

    /// Applies to the segments started from now on.
    pub fn set_segment_max_bytes(&mut self, segment_max_bytes: u64) {
        self.settings.segment_max_bytes = segment_max_bytes;
    }

    pub fn latest_epoch(&self) -> Option<LeaderEpoch> {
        self.epochs.latest_epoch()
    }

    pub fn epoch_end_offset(&self, epoch: LeaderEpoch) -> EpochEndOffset {
        self.epochs.end_offset_for(epoch, self.log_end_offset())
    }

    /// Assigns the next offsets to `records` and returns the offset of the first one.
    pub fn append_new(
        &mut self,
        records: Vec<NewRecord>,
        leader_epoch: LeaderEpoch,
    ) -> Result<Offset, StorageError> {
        let base_offset = self.log_end_offset();
        let stored_records: Vec<Record> = records
            .into_iter()
            .zip(0_u64..)
            .map(|(record, position)| {
                Record::stored(record, base_offset.advanced_by(position), leader_epoch)
            })
            .collect();
        self.append(&stored_records)?;
        Ok(base_offset)
    }

    /// Appends records copied from the leader, which must continue exactly where this log ends.
    pub fn append_replicated(&mut self, records: &[Record]) -> Result<(), StorageError> {
        let expected_offsets = (self.log_end_offset().value()..).map(Offset::new);
        let continues_log = records
            .iter()
            .zip(expected_offsets)
            .all(|(record, expected_offset)| record.offset == expected_offset);
        if !continues_log {
            return Err(StorageError::new(format!(
                "Replicated records do not continue the log at offset {}",
                self.log_end_offset()
            )));
        }
        self.append(records)
    }

    /// Returns the records in `[from, upper_bound)` within the given limits.
    pub fn read(
        &mut self,
        from: Offset,
        upper_bound: Offset,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<Vec<Record>, StorageError> {
        let mut budget = ReadBudget::new(max_records, max_bytes);
        let mut records = Vec::new();
        let containing_segment = self
            .segments
            .partition_point(|segment| segment.base_offset() <= from)
            .saturating_sub(1);

        for segment in &mut self.segments[containing_segment..] {
            let progress = segment.read_into(from, upper_bound, &mut budget, &mut records)?;
            if progress == ReadProgress::ReachedLimit {
                break;
            }
        }
        Ok(records)
    }

    /// Removes every record at or after `offset`.
    pub fn truncate_to(&mut self, offset: Offset) -> Result<(), StorageError> {
        while self.segments.len() > 1 && self.active_segment().base_offset() >= offset {
            if let Some(removed_segment) = self.segments.pop() {
                removed_segment.delete()?;
            }
        }
        self.active_segment_mut().truncate_to(offset)?;
        self.epochs.forget_from(offset);
        Ok(())
    }

    fn append(&mut self, records: &[Record]) -> Result<(), StorageError> {
        if self.active_segment().size_bytes() >= self.settings.segment_max_bytes {
            let next_segment = Segment::create(
                &self.directory,
                self.log_end_offset(),
                self.settings.index_interval_bytes,
            )?;
            self.segments.push(next_segment);
        }

        let sync_to_disk = self.settings.sync_on_append;
        self.active_segment_mut().append(records, sync_to_disk)?;
        for record in records {
            self.epochs
                .record_appended(record.leader_epoch, record.offset);
        }
        Ok(())
    }

    fn active_segment(&self) -> &Segment {
        self.segments.last().expect("a log always has a segment")
    }

    fn active_segment_mut(&mut self) -> &mut Segment {
        self.segments
            .last_mut()
            .expect("a log always has a segment")
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use common::models::record::RecordPayload;

    use super::*;
    use crate::storage::test_directory::TestDirectory;

    const EVERYTHING: usize = usize::MAX;

    fn settings(segment_max_bytes: u64) -> LogSettings {
        LogSettings {
            segment_max_bytes,
            index_interval_bytes: 64,
            sync_on_append: false,
        }
    }

    fn open(directory: &Path, segment_max_bytes: u64) -> PartitionLog {
        PartitionLog::open(directory.to_path_buf(), settings(segment_max_bytes)).unwrap()
    }

    fn append(log: &mut PartitionLog, payloads: &[&str], epoch: u32) -> Offset {
        let records = payloads
            .iter()
            .map(|payload| NewRecord::new(None, RecordPayload::new(*payload)))
            .collect();
        log.append_new(records, LeaderEpoch::new(epoch)).unwrap()
    }

    fn payloads(log: &mut PartitionLog, from: u64, upper_bound: u64) -> Vec<String> {
        log.read(
            Offset::new(from),
            Offset::new(upper_bound),
            EVERYTHING,
            EVERYTHING,
        )
        .unwrap()
        .iter()
        .map(|record| String::from_utf8_lossy(record.payload.bytes()).into_owned())
        .collect()
    }

    #[test]
    fn reads_return_the_requested_offset_range_across_segments() {
        let directory = TestDirectory::new("log-read");
        let mut log = open(directory.path(), 40);

        let first_batch = append(&mut log, &["a", "b", "c"], 0);
        let second_batch = append(&mut log, &["d", "e"], 0);
        append(&mut log, &["f"], 0);

        assert_eq!((first_batch.value(), second_batch.value()), (0, 3));
        assert_eq!(payloads(&mut log, 1, 5), ["b", "c", "d", "e"]);
        assert_eq!(payloads(&mut log, 4, u64::MAX), ["e", "f"]);
        assert!(payloads(&mut log, 6, u64::MAX).is_empty());
    }

    #[test]
    fn reads_stop_at_the_record_limit_but_always_return_one_record() {
        let directory = TestDirectory::new("log-limits");
        let mut log = open(directory.path(), 1024);
        append(&mut log, &["first", "second", "third"], 0);

        let limited_by_count = log.read(Offset::zero(), Offset::new(9), 2, EVERYTHING);
        let limited_by_bytes = log.read(Offset::zero(), Offset::new(9), EVERYTHING, 1);

        assert_eq!(limited_by_count.unwrap().len(), 2);
        assert_eq!(limited_by_bytes.unwrap().len(), 1);
    }

    #[test]
    fn a_reopened_log_continues_where_it_stopped() {
        let directory = TestDirectory::new("log-reopen");
        let mut log = open(directory.path(), 40);
        append(&mut log, &["a", "b", "c"], 1);
        append(&mut log, &["d"], 2);
        drop(log);

        let mut reopened = open(directory.path(), 40);

        assert_eq!(reopened.log_end_offset(), Offset::new(4));
        assert_eq!(reopened.latest_epoch(), Some(LeaderEpoch::new(2)));
        assert_eq!(append(&mut reopened, &["e"], 2), Offset::new(4));
        assert_eq!(
            payloads(&mut reopened, 0, u64::MAX),
            ["a", "b", "c", "d", "e"]
        );
    }

    #[test]
    fn a_write_interrupted_by_a_crash_is_discarded_on_recovery() {
        let directory = TestDirectory::new("log-torn-write");
        let mut log = open(directory.path(), 1024);
        append(&mut log, &["kept"], 0);
        drop(log);

        let segment_path = directory.path().join(format!("{:020}.log", 0));
        let mut stored = fs::read(&segment_path).unwrap();
        stored.extend_from_slice(&[0, 0, 0, 50, 1, 2, 3]);
        fs::write(&segment_path, stored).unwrap();

        let mut recovered = open(directory.path(), 1024);

        assert_eq!(recovered.log_end_offset(), Offset::new(1));
        assert_eq!(append(&mut recovered, &["next"], 0), Offset::new(1));
        assert_eq!(payloads(&mut recovered, 0, u64::MAX), ["kept", "next"]);
    }

    #[test]
    fn truncation_removes_later_records_segments_and_epochs() {
        let directory = TestDirectory::new("log-truncate");
        let mut log = open(directory.path(), 40);
        append(&mut log, &["a", "b", "c"], 1);
        append(&mut log, &["d", "e"], 2);
        append(&mut log, &["f"], 3);

        log.truncate_to(Offset::new(2)).unwrap();

        assert_eq!(log.log_end_offset(), Offset::new(2));
        assert_eq!(log.latest_epoch(), Some(LeaderEpoch::new(1)));
        assert_eq!(payloads(&mut log, 0, u64::MAX), ["a", "b"]);
        assert_eq!(append(&mut log, &["x"], 4), Offset::new(2));
        assert_eq!(payloads(&mut log, 0, u64::MAX), ["a", "b", "x"]);
    }

    #[test]
    fn replicated_records_must_continue_the_log() {
        let directory = TestDirectory::new("log-replicated");
        let mut leader_log = open(&directory.path().join("leader"), 1024);
        let mut follower_log = open(&directory.path().join("follower"), 1024);
        append(&mut leader_log, &["a", "b"], 0);
        let records = leader_log
            .read(Offset::zero(), Offset::new(2), EVERYTHING, EVERYTHING)
            .unwrap();

        assert!(follower_log.append_replicated(&records[1..]).is_err());
        follower_log.append_replicated(&records).unwrap();

        assert_eq!(payloads(&mut follower_log, 0, u64::MAX), ["a", "b"]);
    }
}
