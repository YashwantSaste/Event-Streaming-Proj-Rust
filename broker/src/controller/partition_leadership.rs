use std::collections::BTreeSet;

use common::models::cluster::PartitionMetadata;
use common::models::identifiers::BrokerId;

/// The rules that decide who leads a partition when brokers fail and return.
///
/// A new leader is taken from the in-sync replicas, because only they are known to hold
/// every acknowledged record. When none of them is alive the partition stays offline, unless
/// the topic allows unclean election and accepts losing records to stay available.
pub struct PartitionLeadership;

impl PartitionLeadership {
    /// Returns whether the partition changed.
    pub fn remove_failed_replica(
        partition: &mut PartitionMetadata,
        failed_broker: BrokerId,
        alive_brokers: &BTreeSet<BrokerId>,
        unclean_election_allowed: bool,
    ) -> bool {
        if !partition.replicas.contains(&failed_broker) {
            return false;
        }

        // The last in-sync replica stays listed: it is the only one that may lead again without data loss.
        let other_replicas_are_in_sync = partition.in_sync_replicas.len() > 1;
        let leaves_in_sync_replicas =
            other_replicas_are_in_sync && partition.in_sync_replicas.contains(&failed_broker);
        if leaves_in_sync_replicas {
            let remaining_in_sync = partition
                .in_sync_replicas
                .iter()
                .copied()
                .filter(|replica| *replica != failed_broker)
                .collect();
            Self::decide_in_sync_replicas(partition, remaining_in_sync);
        }

        let loses_leader = partition.leader == Some(failed_broker);
        if loses_leader {
            let can_take_over = |replica: &&BrokerId| {
                **replica != failed_broker && alive_brokers.contains(*replica)
            };
            let in_sync_successor = partition
                .in_sync_replicas
                .iter()
                .find(can_take_over)
                .copied();
            let out_of_sync_successor = partition
                .replicas
                .iter()
                .find(can_take_over)
                .copied()
                .filter(|_| unclean_election_allowed);

            Self::elect(partition, in_sync_successor.or(out_of_sync_successor));
        }
        leaves_in_sync_replicas || loses_leader
    }

    /// Returns whether the partition changed.
    pub fn restore_replica(
        partition: &mut PartitionMetadata,
        restored_broker: BrokerId,
        unclean_election_allowed: bool,
    ) -> bool {
        let is_offline_replica =
            partition.leader.is_none() && partition.replicas.contains(&restored_broker);
        let may_lead =
            partition.in_sync_replicas.contains(&restored_broker) || unclean_election_allowed;
        if !is_offline_replica || !may_lead {
            return false;
        }

        Self::elect(partition, Some(restored_broker));
        true
    }

    /// Every decision gets a new version, including one that confirms the current replicas:
    /// that is what invalidates changes the leader proposed earlier and never heard back about.
    pub fn decide_in_sync_replicas(
        partition: &mut PartitionMetadata,
        in_sync_replicas: Vec<BrokerId>,
    ) {
        partition.in_sync_replicas = in_sync_replicas;
        partition.in_sync_replicas_version += 1;
    }

    fn elect(partition: &mut PartitionMetadata, leader: Option<BrokerId>) {
        if let Some(leader) = leader {
            let elected_uncleanly = !partition.in_sync_replicas.contains(&leader);
            if elected_uncleanly {
                Self::decide_in_sync_replicas(partition, vec![leader]);
            }
        }
        partition.leader = leader;
        partition.leader_epoch = partition.leader_epoch.next();
    }
}

#[cfg(test)]
mod tests {
    use common::models::identifiers::LeaderEpoch;

    use super::*;

    fn brokers(ids: &[u32]) -> Vec<BrokerId> {
        ids.iter().copied().map(BrokerId::new).collect()
    }

    fn partition(
        replicas: &[u32],
        in_sync_replicas: &[u32],
        leader: Option<u32>,
    ) -> PartitionMetadata {
        PartitionMetadata {
            replicas: brokers(replicas),
            in_sync_replicas: brokers(in_sync_replicas),
            in_sync_replicas_version: 0,
            leader: leader.map(BrokerId::new),
            leader_epoch: LeaderEpoch::new(7),
        }
    }

    fn fail(partition: &mut PartitionMetadata, failed: u32, alive: &[u32], unclean: bool) -> bool {
        let alive_brokers = brokers(alive).into_iter().collect();
        PartitionLeadership::remove_failed_replica(
            partition,
            BrokerId::new(failed),
            &alive_brokers,
            unclean,
        )
    }

    #[test]
    fn an_in_sync_replica_takes_over_when_the_leader_fails() {
        let mut partition = partition(&[1, 2, 3], &[1, 2, 3], Some(1));

        assert!(fail(&mut partition, 1, &[2, 3], false));

        assert_eq!(
            partition,
            self::partition(&[1, 2, 3], &[2, 3], Some(2)).decided_at(8, 1)
        );
    }

    #[test]
    fn a_failed_follower_only_leaves_the_in_sync_replicas() {
        let mut partition = partition(&[1, 2, 3], &[1, 2, 3], Some(1));

        assert!(fail(&mut partition, 3, &[1, 2], false));

        assert_eq!(
            partition,
            self::partition(&[1, 2, 3], &[1, 2], Some(1)).decided_at(7, 1)
        );
    }

    #[test]
    fn the_partition_goes_offline_rather_than_electing_an_out_of_sync_replica() {
        let mut partition = partition(&[1, 2, 3], &[1], Some(1));

        assert!(fail(&mut partition, 1, &[2, 3], false));

        assert_eq!(
            partition,
            self::partition(&[1, 2, 3], &[1], None).decided_at(8, 0)
        );
    }

    #[test]
    fn unclean_election_trades_consistency_for_availability() {
        let mut partition = partition(&[1, 2, 3], &[1], Some(1));

        assert!(fail(&mut partition, 1, &[2, 3], true));

        assert_eq!(
            partition,
            self::partition(&[1, 2, 3], &[2], Some(2)).decided_at(8, 1)
        );
    }

    #[test]
    fn only_the_last_in_sync_replica_revives_an_offline_partition() {
        let mut partition = partition(&[1, 2, 3], &[1], None);

        let out_of_sync_revived =
            PartitionLeadership::restore_replica(&mut partition, BrokerId::new(2), false);
        let in_sync_revived =
            PartitionLeadership::restore_replica(&mut partition, BrokerId::new(1), false);

        assert!(!out_of_sync_revived);
        assert!(in_sync_revived);
        assert_eq!(
            partition,
            self::partition(&[1, 2, 3], &[1], Some(1)).decided_at(8, 0)
        );
    }

    trait Decided {
        fn decided_at(self, leader_epoch: u32, in_sync_replicas_version: u64) -> Self;
    }

    impl Decided for PartitionMetadata {
        fn decided_at(mut self, leader_epoch: u32, in_sync_replicas_version: u64) -> Self {
            self.leader_epoch = LeaderEpoch::new(leader_epoch);
            self.in_sync_replicas_version = in_sync_replicas_version;
            self
        }
    }
}
