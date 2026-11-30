use std::fmt::Write;

use common::protocol::operations::{PartitionStatus, TrafficCounters};

use crate::cluster_monitor::ClusterObservation;
use crate::cluster_views::{GroupView, HealthView};
use crate::metrics_history::MetricsSample;

const METRIC_PREFIX: &str = "eventstream";

/// One number read from `S` and exposed under a metric name.
struct ExposedNumber<S> {
    name: &'static str,
    help: &'static str,
    read: fn(&S) -> u64,
}

const BROKER_COUNTERS: [ExposedNumber<TrafficCounters>; 6] = [
    ExposedNumber {
        name: "broker_records_produced_total",
        help: "Records written to the broker",
        read: |traffic| traffic.records_produced,
    },
    ExposedNumber {
        name: "broker_bytes_produced_total",
        help: "Bytes written to the broker",
        read: |traffic| traffic.bytes_produced,
    },
    ExposedNumber {
        name: "broker_records_fetched_total",
        help: "Records read from the broker",
        read: |traffic| traffic.records_fetched,
    },
    ExposedNumber {
        name: "broker_bytes_fetched_total",
        help: "Bytes read from the broker",
        read: |traffic| traffic.bytes_fetched,
    },
    ExposedNumber {
        name: "broker_requests_total",
        help: "Requests the broker answered",
        read: |traffic| traffic.requests_handled,
    },
    ExposedNumber {
        name: "broker_requests_failed_total",
        help: "Requests the broker answered with an error",
        read: |traffic| traffic.requests_failed,
    },
];

const PARTITION_GAUGES: [ExposedNumber<PartitionStatus>; 3] = [
    ExposedNumber {
        name: "partition_log_end_offset",
        help: "Offset after the last stored record",
        read: |partition| partition.log_end_offset.value(),
    },
    ExposedNumber {
        name: "partition_high_watermark",
        help: "Offset after the last committed record",
        read: |partition| partition.high_watermark.value(),
    },
    ExposedNumber {
        name: "partition_size_bytes",
        help: "Bytes the partition occupies on its leader",
        read: |partition| partition.size_bytes,
    },
];
/// The current state of the cluster in the Prometheus text format, for scraping into a
/// monitoring system that keeps history for longer than the gateway does.
pub struct PrometheusText {
    text: String,
}

impl PrometheusText {
    pub fn of(observation: &ClusterObservation) -> String {
        let mut exposition = Self {
            text: String::new(),
        };
        exposition.describe_cluster(observation);
        exposition.describe_brokers(observation);
        exposition.describe_partitions(observation);
        exposition.describe_consumer_groups(observation);
        exposition.text
    }

    fn describe_cluster(&mut self, observation: &ClusterObservation) {
        let health = HealthView::of(observation);
        self.metric(
            "brokers_alive",
            "gauge",
            "Brokers the controller considers alive",
        );
        self.value("brokers_alive", "", health.brokers_alive);
        self.metric(
            "brokers_total",
            "gauge",
            "Brokers registered with the cluster",
        );
        self.value("brokers_total", "", health.brokers_total);
        self.metric("has_controller", "gauge", "1 while a controller is active");
        self.value(
            "has_controller",
            "",
            u8::from(health.controller_id.is_some()),
        );
        self.metric("partitions_offline", "gauge", "Partitions without a leader");
        self.value("partitions_offline", "", health.offline_partitions);
        self.metric(
            "partitions_under_replicated",
            "gauge",
            "Partitions with fewer in-sync replicas than replicas",
        );
        self.value(
            "partitions_under_replicated",
            "",
            health.under_replicated_partitions,
        );
        self.metric(
            "partitions_below_min_in_sync",
            "gauge",
            "Partitions refusing fully acknowledged writes for lack of in-sync replicas",
        );
        self.value(
            "partitions_below_min_in_sync",
            "",
            health.partitions_below_min_in_sync,
        );
    }

    fn describe_brokers(&mut self, observation: &ClusterObservation) {
        for counter in BROKER_COUNTERS {
            self.metric(counter.name, "counter", counter.help);
            for (broker_id, status) in &observation.broker_statuses {
                let labels = format!("broker=\"{broker_id}\"");
                self.value(counter.name, &labels, (counter.read)(&status.traffic));
            }
        }
    }

    fn describe_partitions(&mut self, observation: &ClusterObservation) {
        let leader_statuses: Vec<&PartitionStatus> = observation
            .partitions()
            .filter_map(|(partition, _)| observation.leader_status(&partition))
            .collect();
        for gauge in PARTITION_GAUGES {
            self.metric(gauge.name, "gauge", gauge.help);
            for status in &leader_statuses {
                let labels = format!(
                    "topic=\"{}\",partition=\"{}\"",
                    status.partition.topic, status.partition.partition_id
                );
                self.value(gauge.name, &labels, (gauge.read)(status));
            }
        }
    }
    fn describe_consumer_groups(&mut self, observation: &ClusterObservation) {
        self.metric(
            "consumer_group_lag",
            "gauge",
            "Committed records the group has not consumed yet",
        );
        for group in GroupView::all(observation) {
            for partition in &group.partitions {
                if let Some(lag) = partition.lag {
                    let labels = format!(
                        "group=\"{}\",topic=\"{}\",partition=\"{}\"",
                        group.group_id, partition.topic, partition.partition
                    );
                    self.value("consumer_group_lag", &labels, lag);
                }
            }
        }
    }

    fn metric(&mut self, name: &str, kind: &str, help: &str) {
        let _ = writeln!(self.text, "# HELP {METRIC_PREFIX}_{name} {help}");
        let _ = writeln!(self.text, "# TYPE {METRIC_PREFIX}_{name} {kind}");
    }

    fn value(&mut self, name: &str, labels: &str, value: impl std::fmt::Display) {
        let labels = if labels.is_empty() {
            String::new()
        } else {
            format!("{{{labels}}}")
        };
        let _ = writeln!(self.text, "{METRIC_PREFIX}_{name}{labels} {value}");
    }
}

/// The metrics history as a table, for spreadsheets and ad-hoc analysis.
pub struct CsvExport;

impl CsvExport {
    const HEADER: &'static str = "timestamp_ms,records_in_per_second,bytes_in_per_second,\
        records_out_per_second,bytes_out_per_second,requests_per_second,\
        failed_requests_per_second,brokers_alive,offline_partitions,\
        under_replicated_partitions,total_consumer_lag,stored_bytes";

    pub fn of(samples: &[MetricsSample]) -> String {
        let mut csv = String::from(Self::HEADER);
        csv.push('\n');
        for sample in samples {
            let _ = writeln!(
                csv,
                "{},{:.3},{:.3},{:.3},{:.3},{:.3},{:.3},{},{},{},{},{}",
                sample.timestamp,
                sample.records_in_per_second,
                sample.bytes_in_per_second,
                sample.records_out_per_second,
                sample.bytes_out_per_second,
                sample.requests_per_second,
                sample.failed_requests_per_second,
                sample.brokers_alive,
                sample.offline_partitions,
                sample.under_replicated_partitions,
                sample.total_consumer_lag,
                sample.stored_bytes,
            );
        }
        csv
    }
}
