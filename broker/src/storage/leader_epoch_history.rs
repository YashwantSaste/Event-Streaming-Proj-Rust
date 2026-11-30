use common::models::identifiers::{LeaderEpoch, Offset};
use common::protocol::replication::EpochEndOffset;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct EpochStart {
    epoch: LeaderEpoch,
    start_offset: Offset,
}

/// Which leader epoch wrote which range of the log.
///
/// Two replicas hold the same records up to the end of the last epoch they both know, which is
/// how a follower finds the point where its log diverged from the leader's.
#[derive(Debug, Default)]
pub struct LeaderEpochHistory {
    epoch_starts: Vec<EpochStart>,
}

impl LeaderEpochHistory {
    pub fn record_appended(&mut self, epoch: LeaderEpoch, offset: Offset) {
        let starts_new_epoch = self.latest_epoch().is_none_or(|latest| epoch > latest);
        if starts_new_epoch {
            self.epoch_starts.push(EpochStart {
                epoch,
                start_offset: offset,
            });
        }
    }

    pub fn latest_epoch(&self) -> Option<LeaderEpoch> {
        self.epoch_starts.last().map(|latest| latest.epoch)
    }

    /// Where the newest epoch not after `requested_epoch` ends in this log.
    /// A log that knows no such epoch shares nothing with the asking replica.
    pub fn end_offset_for(&self, requested_epoch: LeaderEpoch, log_end: Offset) -> EpochEndOffset {
        let later_epochs_from = self
            .epoch_starts
            .partition_point(|start| start.epoch <= requested_epoch);
        let Some(known_epoch) = later_epochs_from.checked_sub(1) else {
            return EpochEndOffset {
                epoch: LeaderEpoch::default(),
                end_offset: Offset::zero(),
            };
        };

        EpochEndOffset {
            epoch: self.epoch_starts[known_epoch].epoch,
            end_offset: self
                .epoch_starts
                .get(later_epochs_from)
                .map_or(log_end, |next_epoch| next_epoch.start_offset),
        }
    }

    pub fn forget_from(&mut self, offset: Offset) {
        self.epoch_starts
            .retain(|start| start.start_offset < offset);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn history(epoch_starts: &[(u32, u64)]) -> LeaderEpochHistory {
        let mut history = LeaderEpochHistory::default();
        for (epoch, start_offset) in epoch_starts {
            history.record_appended(LeaderEpoch::new(*epoch), Offset::new(*start_offset));
        }
        history
    }

    fn end_offset(history: &LeaderEpochHistory, epoch: u32, log_end: u64) -> (u32, u64) {
        let end = history.end_offset_for(LeaderEpoch::new(epoch), Offset::new(log_end));
        (end.epoch.value(), end.end_offset.value())
    }

    #[test]
    fn an_epoch_ends_where_the_next_one_starts() {
        let history = history(&[(1, 0), (2, 5), (4, 8)]);

        assert_eq!(end_offset(&history, 1, 12), (1, 5));
        assert_eq!(end_offset(&history, 2, 12), (2, 8));
        assert_eq!(end_offset(&history, 4, 12), (4, 12));
    }

    #[test]
    fn an_unknown_epoch_resolves_to_the_newest_earlier_epoch() {
        let history = history(&[(1, 0), (2, 5), (4, 8)]);

        assert_eq!(end_offset(&history, 3, 12), (2, 8));
        assert_eq!(end_offset(&history, 0, 12), (0, 0));
    }

    #[test]
    fn truncation_forgets_epochs_that_started_at_or_after_the_cut() {
        let mut history = history(&[(1, 0), (2, 5), (4, 8)]);

        history.forget_from(Offset::new(6));

        assert_eq!(history.latest_epoch(), Some(LeaderEpoch::new(2)));
        assert_eq!(end_offset(&history, 4, 6), (2, 6));
    }
}
