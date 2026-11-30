use std::collections::{BTreeMap, VecDeque};
use std::sync::Mutex;
use std::time::Instant;

use common::models::identifiers::{Timestamp, TopicName};
use common::protocol::operations::TrafficCounters;
use common::sync::PoisonTolerantMutex;
use serde::Serialize;

use crate::cluster_monitor::ClusterObservation;
use crate::cluster_views::{GroupView, HealthView};

/// The cluster's activity over one sampling interval.
#[derive(Debug, Clone, Serialize)]
pub struct MetricsSample {
    pub timestamp: Timestamp,
    pub records_in_per_second: f64,
    pub bytes_in_per_second: f64,
    pub records_out_per_second: f64,
    pub bytes_out_per_second: f64,
    pub requests_per_second: f64,
    pub failed_requests_per_second: f64,
    pub brokers_alive: usize,
    pub offline_partitions: usize,
    pub under_replicated_partitions: usize,
    pub total_consumer_lag: u64,
    pub stored_bytes: u64,
    pub topic_records_in_per_second: BTreeMap<TopicName, f64>,
}

/// Counters added up over the brokers. Each only grows while brokers keep running, so the
/// difference between two readings is what happened in between.
#[derive(Default)]
struct RunningTotals {
    traffic: TrafficCounters,
    records_per_topic: BTreeMap<TopicName, u64>,
}

impl RunningTotals {
    fn of(observation: &ClusterObservation) -> Self {
        let mut totals = Self::default();
        for status in observation.broker_statuses.values() {
            let (sum, broker) = (&mut totals.traffic, &status.traffic);
            sum.records_produced += broker.records_produced;
            sum.bytes_produced += broker.bytes_produced;
            sum.records_fetched += broker.records_fetched;
            sum.bytes_fetched += broker.bytes_fetched;
            sum.requests_handled += broker.requests_handled;
            sum.requests_failed += broker.requests_failed;
        }
        for (partition, _) in observation.partitions() {
            if let Some(leader_status) = observation.leader_status(&partition) {
                *totals.records_per_topic.entry(partition.topic).or_default() +=
                    leader_status.log_end_offset.value();
            }
        }
        totals
    }
}

struct Reading {
    taken_at: Instant,
    totals: RunningTotals,
}

/// The most recent samples, kept in memory only: they start afresh with the gateway.
pub struct MetricsHistory {
    capacity: usize,
    samples: Mutex<VecDeque<MetricsSample>>,
    previous_reading: Mutex<Option<Reading>>,
}

impl MetricsHistory {
    pub fn keeping(capacity: usize) -> Self {
        Self {
            capacity,
            samples: Mutex::new(VecDeque::with_capacity(capacity)),
            previous_reading: Mutex::new(None),
        }
    }

    pub fn samples(&self) -> Vec<MetricsSample> {
        self.samples.acquire().iter().cloned().collect()
    }

    /// Turns the change since the previous observation into a sample. The first observation
    /// only sets the baseline, because a rate needs two readings.
    pub fn record(&self, observation: &ClusterObservation) {
        let current = Reading {
            taken_at: Instant::now(),
            totals: RunningTotals::of(observation),
        };
        let mut previous_reading = self.previous_reading.acquire();
        let sample = previous_reading
            .as_ref()
            .and_then(|previous| Self::sample_between(previous, &current, observation));
        *previous_reading = Some(current);
        drop(previous_reading);

        if let Some(sample) = sample {
            let mut samples = self.samples.acquire();
            if samples.len() == self.capacity {
                samples.pop_front();
            }
            samples.push_back(sample);
        }
    }

    fn sample_between(
        previous: &Reading,
        current: &Reading,
        observation: &ClusterObservation,
    ) -> Option<MetricsSample> {
        let elapsed_seconds = current
            .taken_at
            .duration_since(previous.taken_at)
            .as_secs_f64();
        if elapsed_seconds <= 0.0 {
            return None;
        }
        // A restarted broker counts from zero again, which must not show up as negative traffic.
        let rate = |now: u64, before: u64| now.saturating_sub(before) as f64 / elapsed_seconds;
        let (now, before) = (&current.totals.traffic, &previous.totals.traffic);
        let health = HealthView::of(observation);

        let topic_records_in_per_second = current
            .totals
            .records_per_topic
            .iter()
            .map(|(topic, records_now)| {
                let records_before = previous.totals.records_per_topic.get(topic);
                let rate_of_topic = rate(*records_now, *records_before.unwrap_or(records_now));
                (topic.clone(), rate_of_topic)
            })
            .collect();

        Some(MetricsSample {
            timestamp: observation.observed_at,
            records_in_per_second: rate(now.records_produced, before.records_produced),
            bytes_in_per_second: rate(now.bytes_produced, before.bytes_produced),
            records_out_per_second: rate(now.records_fetched, before.records_fetched),
            bytes_out_per_second: rate(now.bytes_fetched, before.bytes_fetched),
            requests_per_second: rate(now.requests_handled, before.requests_handled),
            failed_requests_per_second: rate(now.requests_failed, before.requests_failed),
            brokers_alive: health.brokers_alive,
            offline_partitions: health.offline_partitions,
            under_replicated_partitions: health.under_replicated_partitions,
            total_consumer_lag: GroupView::all(observation)
                .iter()
                .map(|group| group.total_lag)
                .sum(),
            stored_bytes: observation
                .partitions()
                .filter_map(|(partition, _)| observation.leader_status(&partition))
                .map(|leader_status| leader_status.size_bytes)
                .sum(),
            topic_records_in_per_second,
        })
    }
}
