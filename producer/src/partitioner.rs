use std::fmt::{Display, Formatter};
use std::str::FromStr;
use std::sync::atomic::{AtomicU32, Ordering};

use common::error::application_error::ApplicationError;
use common::models::identifiers::PartitionId;
use common::models::record::RecordKey;

/// Decides which partition a record goes to. `partition_count` is never zero.
pub trait Partitioner: Send + Sync {
    fn partition_for(&self, key: Option<&RecordKey>, partition_count: u32) -> PartitionId;
}

#[derive(Default)]
pub struct RoundRobinPartitioner {
    next_partition: AtomicU32,
}

impl Partitioner for RoundRobinPartitioner {
    fn partition_for(&self, _key: Option<&RecordKey>, partition_count: u32) -> PartitionId {
        PartitionId::new(self.next_partition.fetch_add(1, Ordering::Relaxed) % partition_count)
    }
}

/// Records with the same key always land in the same partition, which keeps them in order.
#[derive(Default)]
pub struct KeyHashPartitioner {
    for_records_without_key: RoundRobinPartitioner,
}

impl KeyHashPartitioner {
    /// FNV-1a: stable across processes and versions, unlike the standard library's hasher.
    fn stable_hash(bytes: &[u8]) -> u32 {
        const OFFSET_BASIS: u32 = 0x811c_9dc5;
        const PRIME: u32 = 0x0100_0193;
        bytes.iter().fold(OFFSET_BASIS, |hash, byte| {
            (hash ^ u32::from(*byte)).wrapping_mul(PRIME)
        })
    }
}

impl Partitioner for KeyHashPartitioner {
    fn partition_for(&self, key: Option<&RecordKey>, partition_count: u32) -> PartitionId {
        match key {
            Some(key) => PartitionId::new(Self::stable_hash(key.bytes()) % partition_count),
            None => self
                .for_records_without_key
                .partition_for(None, partition_count),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionerKind {
    KeyHash,
    RoundRobin,
}

impl PartitionerKind {
    const KEY_HASH: &'static str = "key_hash";
    const ROUND_ROBIN: &'static str = "round_robin";

    pub fn create_partitioner(self) -> Box<dyn Partitioner> {
        match self {
            Self::KeyHash => Box::new(KeyHashPartitioner::default()),
            Self::RoundRobin => Box::new(RoundRobinPartitioner::default()),
        }
    }
}

impl Display for PartitionerKind {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::KeyHash => Self::KEY_HASH,
            Self::RoundRobin => Self::ROUND_ROBIN,
        })
    }
}

impl FromStr for PartitionerKind {
    type Err = ApplicationError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            Self::KEY_HASH => Ok(Self::KeyHash),
            Self::ROUND_ROBIN => Ok(Self::RoundRobin),
            other => Err(ApplicationError::new(format!(
                "Unknown partitioner '{other}', expected 'key_hash' or 'round_robin'"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn records_with_the_same_key_share_a_partition() {
        let partitioner = KeyHashPartitioner::default();
        let key = RecordKey::new("customer-42");

        let first = partitioner.partition_for(Some(&key), 8);
        let second = partitioner.partition_for(Some(&key), 8);

        assert_eq!(first, second);
        assert!(first.value() < 8);
    }

    #[test]
    fn records_without_a_key_are_spread_over_all_partitions() {
        let partitioner = KeyHashPartitioner::default();

        let partitions: Vec<u32> = (0..6)
            .map(|_| partitioner.partition_for(None, 3).value())
            .collect();

        assert_eq!(partitions, [0, 1, 2, 0, 1, 2]);
    }
}
