use std::sync::atomic::{AtomicU64, Ordering};

use common::protocol::operations::TrafficCounters;

/// Counts what flows through the broker. Counting must cost next to nothing, so every
/// counter is a single atomic that is only ever added to.
#[derive(Default)]
pub struct TrafficMeter {
    records_produced: AtomicU64,
    bytes_produced: AtomicU64,
    records_fetched: AtomicU64,
    bytes_fetched: AtomicU64,
    requests_handled: AtomicU64,
    requests_failed: AtomicU64,
}

impl TrafficMeter {
    pub fn count_produced(&self, records: usize, bytes: usize) {
        Self::add(&self.records_produced, records);
        Self::add(&self.bytes_produced, bytes);
    }

    pub fn count_fetched(&self, records: usize, bytes: usize) {
        Self::add(&self.records_fetched, records);
        Self::add(&self.bytes_fetched, bytes);
    }

    pub fn count_request(&self, succeeded: bool) {
        Self::add(&self.requests_handled, 1);
        if !succeeded {
            Self::add(&self.requests_failed, 1);
        }
    }

    pub fn counters(&self) -> TrafficCounters {
        let read = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        TrafficCounters {
            records_produced: read(&self.records_produced),
            bytes_produced: read(&self.bytes_produced),
            records_fetched: read(&self.records_fetched),
            bytes_fetched: read(&self.bytes_fetched),
            requests_handled: read(&self.requests_handled),
            requests_failed: read(&self.requests_failed),
        }
    }

    fn add(counter: &AtomicU64, amount: usize) {
        counter.fetch_add(amount as u64, Ordering::Relaxed);
    }
}
