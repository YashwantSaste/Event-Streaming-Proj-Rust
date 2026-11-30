use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use common::error::storage_error::StorageError;
use common::models::identifiers::Offset;
use common::models::record::Record;
use common::serialization::CompactBinary;

use crate::storage::checksummed_frame::{ChecksummedFrame, DecodedFrame};
use crate::storage::leader_epoch_history::LeaderEpochHistory;

const SEGMENT_EXTENSION: &str = "log";
const READ_CHUNK_BYTES: usize = 64 * 1024;

/// How much one read may still return. The first record is always admitted, so a record
/// larger than the byte limit can still be read.
pub struct ReadBudget {
    remaining_records: usize,
    remaining_bytes: usize,
    is_untouched: bool,
}

impl ReadBudget {
    pub fn new(max_records: usize, max_bytes: usize) -> Self {
        Self {
            remaining_records: max_records,
            remaining_bytes: max_bytes,
            is_untouched: true,
        }
    }

    fn admits(&self, record_bytes: usize) -> bool {
        self.remaining_records > 0 && (self.is_untouched || record_bytes <= self.remaining_bytes)
    }

    fn spend(&mut self, record_bytes: usize) {
        self.remaining_records -= 1;
        self.remaining_bytes = self.remaining_bytes.saturating_sub(record_bytes);
        self.is_untouched = false;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadProgress {
    ReachedSegmentEnd,
    ReachedLimit,
}

#[derive(Debug, Clone, Copy)]
struct IndexEntry {
    offset: Offset,
    position: u64,
}

/// One file of a partition log, holding the records from `base_offset` onwards.
pub struct Segment {
    base_offset: Offset,
    path: PathBuf,
    file: File,
    size_bytes: u64,
    next_offset: Offset,
    /// File positions of some records, so a read scans at most `index_interval_bytes` to find its start.
    sparse_index: Vec<IndexEntry>,
    bytes_since_index_entry: u64,
    index_interval_bytes: u64,
}

impl Segment {
    pub fn create(
        directory: &Path,
        base_offset: Offset,
        index_interval_bytes: u64,
    ) -> Result<Self, StorageError> {
        let path = directory.join(Self::file_name(base_offset));
        Ok(Self {
            file: Self::open_file(&path)?,
            base_offset,
            path,
            size_bytes: 0,
            next_offset: base_offset,
            sparse_index: Vec::new(),
            bytes_since_index_entry: 0,
            index_interval_bytes,
        })
    }

    /// Rebuilds the in-memory state from the file and cuts off a write that a crash interrupted.
    pub fn recover(
        directory: &Path,
        base_offset: Offset,
        index_interval_bytes: u64,
        epochs: &mut LeaderEpochHistory,
    ) -> Result<Self, StorageError> {
        let mut segment = Self::create(directory, base_offset, index_interval_bytes)?;
        let stored = fs::read(&segment.path).map_err(|error| segment.failed("read", error))?;
        let (frames, intact_bytes) = ChecksummedFrame::intact_prefix(&stored);

        let mut frame_ends = frames.iter().skip(1).map(|(position, _)| *position);
        for (position, body) in &frames {
            let record: Record = CompactBinary::decode(body)?;
            if record.offset != segment.next_offset {
                return Err(StorageError::new(format!(
                    "Segment {} holds offset {} where {} was expected",
                    segment.path.display(),
                    record.offset,
                    segment.next_offset
                )));
            }
            let frame_end = frame_ends.next().unwrap_or(intact_bytes);
            segment.note_appended(
                record.offset,
                *position as u64,
                (frame_end - position) as u64,
            );
            segment.next_offset = record.offset.next();
            epochs.record_appended(record.leader_epoch, record.offset);
        }

        if intact_bytes < stored.len() {
            segment.resize_file(intact_bytes as u64)?;
        }
        segment.size_bytes = intact_bytes as u64;
        Ok(segment)
    }

    pub fn base_offset_of(path: &Path) -> Option<Offset> {
        let is_segment = path
            .extension()
            .is_some_and(|extension| extension == SEGMENT_EXTENSION);
        let base_offset = path.file_stem()?.to_str()?.parse::<Offset>().ok()?;
        is_segment.then_some(base_offset)
    }

    pub fn base_offset(&self) -> Offset {
        self.base_offset
    }

    pub fn next_offset(&self) -> Offset {
        self.next_offset
    }

    pub fn size_bytes(&self) -> u64 {
        self.size_bytes
    }

    pub fn append(&mut self, records: &[Record], sync_to_disk: bool) -> Result<(), StorageError> {
        let Some(last_record) = records.last() else {
            return Ok(());
        };

        let mut encoded = Vec::new();
        let mut frame_starts = Vec::with_capacity(records.len() + 1);
        for record in records {
            frame_starts.push(encoded.len());
            ChecksummedFrame::append_to(&mut encoded, &CompactBinary::encode(record)?)?;
        }
        frame_starts.push(encoded.len());

        if let Err(error) = self.write_at_end(&encoded, sync_to_disk) {
            // Remove whatever part of the batch reached the file so the next append starts clean.
            let _ = self.resize_file(self.size_bytes);
            return Err(self.failed("append to", error));
        }

        for (record, frame) in records.iter().zip(frame_starts.windows(2)) {
            let position = self.size_bytes + frame[0] as u64;
            self.note_appended(record.offset, position, (frame[1] - frame[0]) as u64);
        }
        self.size_bytes += encoded.len() as u64;
        self.next_offset = last_record.offset.next();
        Ok(())
    }

    /// Appends the records in `[from, upper_bound)` to `records` until the budget is spent.
    pub fn read_into(
        &mut self,
        from: Offset,
        upper_bound: Offset,
        budget: &mut ReadBudget,
        records: &mut Vec<Record>,
    ) -> Result<ReadProgress, StorageError> {
        let mut position = self.position_at_or_before(from);
        let mut chunk_bytes = READ_CHUNK_BYTES;

        while position < self.size_bytes {
            let chunk = self.read_chunk(position, chunk_bytes)?;
            let mut scanned_bytes = 0;

            loop {
                match ChecksummedFrame::decode(&chunk[scanned_bytes..]) {
                    DecodedFrame::Intact { body, frame_bytes } => {
                        let record: Record = CompactBinary::decode(body)?;
                        scanned_bytes += frame_bytes;
                        if record.offset < from {
                            continue;
                        }
                        if record.offset >= upper_bound || !budget.admits(frame_bytes) {
                            return Ok(ReadProgress::ReachedLimit);
                        }
                        budget.spend(frame_bytes);
                        records.push(record);
                    }
                    DecodedFrame::Incomplete => break,
                    DecodedFrame::Corrupted => return Err(self.corrupted()),
                }
            }

            if scanned_bytes == 0 {
                let reaches_segment_end = position + chunk.len() as u64 >= self.size_bytes;
                if reaches_segment_end {
                    return Err(self.corrupted());
                }
                chunk_bytes = self.bytes_of_frame_larger_than(&chunk)?;
            } else {
                chunk_bytes = READ_CHUNK_BYTES;
            }
            position += scanned_bytes as u64;
        }

        Ok(ReadProgress::ReachedSegmentEnd)
    }

    /// Removes every record at or after `offset`.
    pub fn truncate_to(&mut self, offset: Offset) -> Result<(), StorageError> {
        if offset >= self.next_offset {
            return Ok(());
        }

        let scan_start = self.position_at_or_before(offset);
        let tail = self.read_chunk(scan_start, usize::MAX)?;
        let mut kept_bytes = 0;
        while let DecodedFrame::Intact { body, frame_bytes } =
            ChecksummedFrame::decode(&tail[kept_bytes..])
        {
            let record: Record = CompactBinary::decode(body)?;
            if record.offset >= offset {
                break;
            }
            kept_bytes += frame_bytes;
        }

        let truncated_size = scan_start + kept_bytes as u64;
        self.resize_file(truncated_size)?;
        self.size_bytes = truncated_size;
        self.next_offset = offset.max(self.base_offset);
        self.sparse_index.retain(|entry| entry.offset < offset);
        self.bytes_since_index_entry = self
            .sparse_index
            .last()
            .map_or(0, |entry| truncated_size - entry.position);
        Ok(())
    }

    pub fn delete(self) -> Result<(), StorageError> {
        let Self { path, file, .. } = self;
        drop(file);
        fs::remove_file(&path).map_err(|error| {
            StorageError::with_cause(
                format!("Failed to delete segment {}", path.display()),
                error,
            )
        })
    }

    fn file_name(base_offset: Offset) -> String {
        format!("{:020}.{SEGMENT_EXTENSION}", base_offset.value())
    }

    fn open_file(path: &Path) -> Result<File, StorageError> {
        // Opened for writing rather than appending: truncation needs full write access on Windows.
        OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .map_err(|error| {
                StorageError::with_cause(
                    format!("Failed to open segment {}", path.display()),
                    error,
                )
            })
    }

    fn write_at_end(&mut self, encoded: &[u8], sync_to_disk: bool) -> std::io::Result<()> {
        self.file.seek(SeekFrom::Start(self.size_bytes))?;
        self.file.write_all(encoded)?;
        if sync_to_disk {
            self.file.sync_data()?;
        }
        Ok(())
    }

    fn note_appended(&mut self, offset: Offset, position: u64, frame_bytes: u64) {
        let is_due = self.bytes_since_index_entry >= self.index_interval_bytes;
        if self.sparse_index.is_empty() || is_due {
            self.sparse_index.push(IndexEntry { offset, position });
            self.bytes_since_index_entry = 0;
        }
        self.bytes_since_index_entry += frame_bytes;
    }

    fn position_at_or_before(&self, offset: Offset) -> u64 {
        let later_entries_from = self
            .sparse_index
            .partition_point(|entry| entry.offset <= offset);
        later_entries_from
            .checked_sub(1)
            .map_or(0, |entry| self.sparse_index[entry].position)
    }

    fn read_chunk(&mut self, position: u64, max_bytes: usize) -> Result<Vec<u8>, StorageError> {
        let available_bytes = self.size_bytes.saturating_sub(position);
        let chunk_bytes = usize::try_from(available_bytes)
            .unwrap_or(usize::MAX)
            .min(max_bytes);
        let mut chunk = vec![0_u8; chunk_bytes];

        let read = self
            .file
            .seek(SeekFrom::Start(position))
            .and_then(|_| self.file.read_exact(&mut chunk));
        read.map_err(|error| self.failed("read", error))?;
        Ok(chunk)
    }

    fn bytes_of_frame_larger_than(&self, chunk: &[u8]) -> Result<usize, StorageError> {
        ChecksummedFrame::declared_frame_bytes(chunk)
            .filter(|frame_bytes| *frame_bytes > chunk.len())
            .ok_or_else(|| self.corrupted())
    }

    fn resize_file(&self, size_bytes: u64) -> Result<(), StorageError> {
        self.file
            .set_len(size_bytes)
            .map_err(|error| self.failed("truncate", error))
    }

    fn failed(&self, operation: &str, error: std::io::Error) -> StorageError {
        StorageError::with_cause(
            format!("Failed to {operation} segment {}", self.path.display()),
            error,
        )
    }

    fn corrupted(&self) -> StorageError {
        StorageError::new(format!("Segment {} is corrupted", self.path.display()))
    }
}
