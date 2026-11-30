//! End-to-end behaviour of a cluster of real brokers talking over real connections.

mod support;

use std::collections::BTreeSet;
use std::ops::Range;

use client::admin_client::AdminClient;
use common::error::protocol_error::ProtocolError;
use common::logging::log_level::LogLevel;
use common::models::identifiers::BrokerId;
use common::models::partition::TopicPartition;
use common::models::record::{NewRecord, RecordKey, RecordPayload};
use common::models::topic::TopicSettings;
use common::protocol::error_code::ErrorCode;
use common::protocol::protocol_registry::ProtocolRegistry;
use common::protocol::request::Request;
use common::protocol::response::Response;
use common::protocol::serde_wire_protocol::{BinaryFormat, SerdeWireProtocol};
use common::protocol::wire_protocol::WireProtocol;
use producer::producer_client::ProducerClient;
use support::{
    TestCluster, consume_payloads, eventually, partition, poll_until_assigned, replicated_topic,
    topic,
};

fn numbered(prefix: &str, numbers: Range<u32>) -> Vec<String> {
    numbers.map(|number| format!("{prefix}-{number}")).collect()
}

async fn produce_all(producer: &ProducerClient, partition: &TopicPartition, payloads: &[String]) {
    for payload in payloads {
        let record = NewRecord::new(None, RecordPayload::new(payload.as_str()));
        producer
            .send_to_partition(partition.clone(), record)
            .await
            .expect("the record is acknowledged");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn records_with_the_same_key_are_consumed_in_the_order_they_were_produced() {
    let cluster = TestCluster::start(1).await;
    let orders = cluster
        .create_topic("orders", replicated_topic(3, 1, 1))
        .await;
    let producer = cluster.producer(&[]);
    for order in 0..30 {
        let customer = format!("customer-{}", order % 5);
        let payload = RecordPayload::new(format!("{customer}:{order}"));
        producer
            .send(&orders, Some(RecordKey::new(customer)), payload)
            .await
            .expect("the order is acknowledged");
    }

    let mut json_consumer = cluster.consumer(&[("client.protocol", "json")]);
    json_consumer.subscribe(vec![orders]).await.unwrap();
    let payloads = consume_payloads(&mut json_consumer, 30).await;

    for customer in 0..5 {
        let customer_prefix = format!("customer-{customer}:");
        let orders_of_customer: Vec<u32> = payloads
            .iter()
            .filter_map(|payload| payload.strip_prefix(&customer_prefix)?.parse().ok())
            .collect();
        let expected_orders: Vec<u32> = (0..30).filter(|order| order % 5 == customer).collect();
        assert_eq!(orders_of_customer, expected_orders);
    }
    cluster.stop().await;
}

/// A custom protocol written against `WireProtocol` directly: the binary protocol with every byte masked.
struct MaskedBinaryProtocol {
    binary: SerdeWireProtocol<BinaryFormat>,
}

impl MaskedBinaryProtocol {
    const NAME: &'static str = "masked-binary";
    const MASK: u8 = 0x5A;

    fn new() -> Self {
        Self {
            binary: SerdeWireProtocol::new(BinaryFormat),
        }
    }

    fn masked(bytes: &[u8]) -> Vec<u8> {
        bytes.iter().map(|byte| byte ^ Self::MASK).collect()
    }
}

impl WireProtocol for MaskedBinaryProtocol {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn encode_request(&self, request: &Request) -> Result<Vec<u8>, ProtocolError> {
        Ok(Self::masked(&self.binary.encode_request(request)?))
    }

    fn decode_request(&self, frame: &[u8]) -> Result<Request, ProtocolError> {
        self.binary.decode_request(&Self::masked(frame))
    }

    fn encode_response(&self, response: &Response) -> Result<Vec<u8>, ProtocolError> {
        Ok(Self::masked(&self.binary.encode_response(response)?))
    }

    fn decode_response(&self, frame: &[u8]) -> Result<Response, ProtocolError> {
        self.binary.decode_response(&Self::masked(frame))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn clients_speak_any_wire_protocol_the_broker_accepts_including_custom_ones() {
    let protocols = ProtocolRegistry::with_built_in_protocols().with(MaskedBinaryProtocol::new());
    let accepts_binary_and_custom = [("network.accepted_protocols", "binary,masked-binary")];
    let cluster = TestCluster::start_customized(1, &accepts_binary_and_custom, protocols).await;
    let greetings = cluster
        .create_topic("greetings", TopicSettings::default())
        .await;

    let custom_protocol_producer = cluster.producer(&[("client.protocol", "masked-binary")]);
    custom_protocol_producer
        .send(
            &greetings,
            None,
            RecordPayload::new("sent in a custom protocol"),
        )
        .await
        .expect("the broker understands the custom protocol");

    let mut binary_consumer = cluster.consumer(&[]);
    binary_consumer
        .subscribe(vec![greetings.clone()])
        .await
        .unwrap();
    let received = consume_payloads(&mut binary_consumer, 1).await;
    assert_eq!(received, ["sent in a custom protocol"]);

    let unaccepted_protocol = [
        ("client.protocol", "json"),
        ("client.retry_max_attempts", "1"),
    ];
    let rejected = cluster
        .producer(&unaccepted_protocol)
        .send(&greetings, None, RecordPayload::new("never arrives"))
        .await
        .expect_err("the broker does not accept JSON here");
    assert!(
        rejected
            .to_string()
            .contains("does not accept wire protocol 'json'"),
        "unexpected error: {rejected}"
    );
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn acknowledged_records_survive_the_loss_of_the_partition_leader() {
    let mut cluster = TestCluster::start(3).await;
    cluster
        .create_topic("payments", replicated_topic(1, 3, 2))
        .await;
    let payments = partition("payments", 0);
    let producer = cluster.producer(&[]);

    let before_failure = numbered("before-failure", 0..40);
    produce_all(&producer, &payments, &before_failure).await;
    let failed_leader = cluster
        .settled_partition(&payments, 3)
        .await
        .leader
        .unwrap();
    cluster.stop_broker(failed_leader.value()).await;

    let after_failure = numbered("after-failure", 0..40);
    produce_all(&producer, &payments, &after_failure).await;

    let surviving = cluster.settled_partition(&payments, 2).await;
    assert_ne!(surviving.leader, Some(failed_leader));
    let mut consumer = cluster.consumer(&[]);
    consumer.assign(vec![payments.clone()]).await.unwrap();
    let consumed = consume_payloads(&mut consumer, 80).await;
    assert_eq!(consumed, [before_failure, after_failure].concat());

    cluster.start_broker(failed_leader.value()).await;
    let recovered = cluster.settled_partition(&payments, 3).await;
    assert!(recovered.in_sync_replicas.contains(&failed_leader));
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn fully_acknowledged_writes_are_refused_while_too_few_replicas_are_in_sync() {
    let mut cluster = TestCluster::start(3).await;
    cluster
        .create_topic("ledger", replicated_topic(1, 3, 3))
        .await;
    let ledger = partition("ledger", 0);
    produce_all(&cluster.producer(&[]), &ledger, &numbered("entry", 0..5)).await;

    let healthy = cluster.settled_partition(&ledger, 3).await;
    let failed_follower = healthy
        .replicas
        .iter()
        .copied()
        .find(|replica| Some(*replica) != healthy.leader)
        .unwrap();
    cluster.stop_broker(failed_follower.value()).await;
    cluster.settled_partition(&ledger, 2).await;

    let impatient = [
        ("client.retry_max_attempts", "1"),
        ("producer.replication_timeout_ms", "300"),
    ];
    let consistent_producer = cluster.producer(&impatient);
    eventually("the leader refuses the write", || async {
        let record = NewRecord::new(None, RecordPayload::new("needs three replicas"));
        let refusal = consistent_producer
            .send_to_partition(ledger.clone(), record)
            .await
            .expect_err("a write must not be acknowledged by two of three required replicas");
        (refusal.error_code() == Some(ErrorCode::NotEnoughInSyncReplicas)).then_some(())
    })
    .await;

    let available_producer = cluster.producer(&[("producer.acks", "leader")]);
    produce_all(&available_producer, &ledger, &numbered("leader-only", 0..1)).await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_consumer_group_shares_partitions_and_rebalances_as_members_come_and_go() {
    let cluster = TestCluster::start(1).await;
    let clicks = cluster
        .create_topic("clicks", replicated_topic(4, 1, 1))
        .await;
    let analytics_group = [("consumer.group_id", "analytics")];

    let mut first = cluster.consumer(&analytics_group);
    first.subscribe(vec![clicks.clone()]).await.unwrap();
    assert_eq!(first.assigned_partitions().len(), 4);

    let mut second = cluster.consumer(&analytics_group);
    second.subscribe(vec![clicks.clone()]).await.unwrap();
    poll_until_assigned(&mut first, 2).await;
    let owned_by_both: BTreeSet<_> = first
        .assigned_partitions()
        .iter()
        .chain(second.assigned_partitions())
        .collect();
    assert_eq!(owned_by_both.len(), 4);

    second.close().await.unwrap();
    poll_until_assigned(&mut first, 4).await;

    let mut silently_dying = cluster.consumer(&analytics_group);
    silently_dying.subscribe(vec![clicks]).await.unwrap();
    poll_until_assigned(&mut first, 2).await;
    drop(silently_dying);
    poll_until_assigned(&mut first, 4).await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_group_resumes_from_its_committed_offsets_and_rejects_stale_commits() {
    let cluster = TestCluster::start(1).await;
    let invoices = cluster
        .create_topic("invoices", TopicSettings::default())
        .await;
    let invoice_partition = partition("invoices", 0);
    let producer = cluster.producer(&[]);
    let archive_group = [("consumer.group_id", "archive")];

    produce_all(&producer, &invoice_partition, &numbered("archived", 0..5)).await;
    let mut archiver = cluster.consumer(&archive_group);
    archiver.subscribe(vec![invoices.clone()]).await.unwrap();
    consume_payloads(&mut archiver, 5).await;
    archiver.commit().await.unwrap();
    archiver.close().await.unwrap();

    let not_yet_archived = numbered("pending", 0..2);
    produce_all(&producer, &invoice_partition, &not_yet_archived).await;
    let mut successor = cluster.consumer(&archive_group);
    successor.subscribe(vec![invoices.clone()]).await.unwrap();
    assert_eq!(consume_payloads(&mut successor, 2).await, not_yet_archived);

    let mut newcomer = cluster.consumer(&archive_group);
    newcomer.subscribe(vec![invoices]).await.unwrap();
    let stale_commit = successor.commit().await.expect_err("the group moved on");
    assert_eq!(
        stale_commit.error_code(),
        Some(ErrorCode::StaleGroupGeneration)
    );
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_controller_takes_over_when_the_active_controller_fails() {
    let mut cluster = TestCluster::start(3).await;
    let failed_controller = cluster.active_controller().await;
    cluster.stop_broker(failed_controller).await;

    cluster
        .create_topic("after-failover", replicated_topic(2, 2, 1))
        .await;

    let new_controller = cluster.active_controller().await;
    assert_ne!(new_controller, failed_controller);
    let admin = AdminClient::new(cluster.client(&cluster.client_settings(&[])));
    eventually("the failed controller is declared dead", || async {
        let brokers = admin.describe_cluster().await.ok()?.cluster;
        let failed_broker_is_dead = !brokers.is_broker_alive(BrokerId::new(failed_controller));
        failed_broker_is_dead.then_some(())
    })
    .await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_broker_added_later_joins_the_cluster_and_replicates_new_topics() {
    let mut cluster = TestCluster::start(3).await;
    let added_broker = BrokerId::new(cluster.add_broker().await);

    cluster
        .create_topic("shipments", replicated_topic(4, 4, 4))
        .await;
    let led_by_added_broker = eventually("the added broker leads a partition", || async {
        let partitions = (0..4).map(|partition_id| partition("shipments", partition_id));
        for candidate in partitions {
            let metadata = cluster.settled_partition(&candidate, 4).await;
            if metadata.leader == Some(added_broker) {
                return Some(candidate);
            }
        }
        None
    })
    .await;

    let shipped = numbered("shipped", 0..10);
    produce_all(&cluster.producer(&[]), &led_by_added_broker, &shipped).await;
    let mut consumer = cluster.consumer(&[]);
    consumer.assign(vec![led_by_added_broker]).await.unwrap();
    assert_eq!(consume_payloads(&mut consumer, 10).await, shipped);
    cluster.stop().await;
}

const FREQUENT_SNAPSHOTS: [(&str, &str); 1] = [("controller.snapshot_entry_threshold", "5")];

#[tokio::test(flavor = "multi_thread")]
async fn topics_records_and_committed_offsets_survive_a_restart_of_the_whole_cluster() {
    let protocols = ProtocolRegistry::with_built_in_protocols();
    let mut cluster = TestCluster::start_customized(3, &FREQUENT_SNAPSHOTS, protocols).await;
    let events = cluster
        .create_topic("events", replicated_topic(1, 3, 2))
        .await;
    let event_partition = partition("events", 0);
    let audit_group = [("consumer.group_id", "audit")];

    let before_restart = numbered("before-restart", 0..10);
    produce_all(&cluster.producer(&[]), &event_partition, &before_restart).await;
    let mut auditor = cluster.consumer(&audit_group);
    auditor.subscribe(vec![events.clone()]).await.unwrap();
    consume_payloads(&mut auditor, 10).await;
    auditor.commit().await.unwrap();
    auditor.close().await.unwrap();

    for broker_id in cluster.running_broker_ids() {
        cluster.stop_broker(broker_id).await;
    }
    for broker_id in 1..=3 {
        cluster.start_broker(broker_id).await;
    }

    let after_restart = numbered("after-restart", 0..1);
    produce_all(&cluster.producer(&[]), &event_partition, &after_restart).await;
    let mut resumed_auditor = cluster.consumer(&audit_group);
    resumed_auditor.subscribe(vec![events]).await.unwrap();
    assert_eq!(
        consume_payloads(&mut resumed_auditor, 1).await,
        after_restart
    );

    let mut reader_from_start = cluster.consumer(&[("consumer.group_id", "replay")]);
    reader_from_start
        .assign(vec![event_partition])
        .await
        .unwrap();
    let replayed = consume_payloads(&mut reader_from_start, 11).await;
    assert_eq!(replayed, [before_restart, after_restart].concat());
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_broker_that_was_down_catches_up_on_metadata_from_a_snapshot() {
    let protocols = ProtocolRegistry::with_built_in_protocols();
    let mut cluster = TestCluster::start_customized(3, &FREQUENT_SNAPSHOTS, protocols).await;
    let absent_broker = 3;
    cluster.stop_broker(absent_broker).await;

    let created_meanwhile: Vec<String> = numbered("created-meanwhile", 0..8);
    for name in &created_meanwhile {
        cluster.create_topic(name, replicated_topic(1, 1, 1)).await;
    }
    let controller = cluster.active_controller().await;
    assert!(
        cluster.has_compacted_metadata_log(controller),
        "the entries the absent broker missed must only be available as a snapshot"
    );
    cluster.start_broker(absent_broker).await;

    let only_the_returned_broker = [(
        "client.bootstrap_servers",
        cluster.broker_address(absent_broker),
    )];
    let overrides: Vec<(&str, &str)> = only_the_returned_broker
        .iter()
        .map(|(key, value)| (*key, value.as_str()))
        .collect();
    let admin = AdminClient::new(cluster.client(&cluster.client_settings(&overrides)));
    eventually("the returned broker knows every topic", || async {
        let known_topics = admin.list_topics().await.ok()?;
        let knows_all = created_meanwhile
            .iter()
            .all(|name| known_topics.contains(&topic(name)));
        knows_all.then_some(())
    })
    .await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_operator_inspects_a_broker_and_changes_settings_while_it_runs() {
    let protocols = ProtocolRegistry::with_built_in_protocols();
    let recording_logs = [("logging.level", "info")];
    let cluster = TestCluster::start_customized(1, &recording_logs, protocols).await;
    let admin = cluster.admin();
    let broker = BrokerId::new(1);
    let audit = cluster
        .create_topic("audit", replicated_topic(1, 1, 1))
        .await;
    let audit_partition = partition("audit", 0);
    produce_all(
        &cluster.producer(&[]),
        &audit_partition,
        &numbered("entry", 0..3),
    )
    .await;
    let mut auditor = cluster.consumer(&[("consumer.group_id", "auditors")]);
    auditor.subscribe(vec![audit.clone()]).await.unwrap();
    consume_payloads(&mut auditor, 3).await;
    auditor.commit().await.unwrap();

    let status = admin.broker_status(broker).await.unwrap();
    let audit_status = &status.partitions[0];
    assert!(status.metadata_is_current);
    assert_eq!(status.controller_id, Some(broker));
    assert_eq!(status.traffic.records_produced, 3);
    assert!(status.traffic.records_fetched >= 3);
    assert!(audit_status.is_leader && audit_status.size_bytes > 0);
    assert_eq!(audit_status.high_watermark.value(), 3);

    let logged = admin
        .broker_logs(broker, 0, 100, LogLevel::Info)
        .await
        .unwrap();
    assert!(
        logged
            .iter()
            .any(|line| line.message.contains("Leading audit-0"))
    );
    let last_seen = logged.last().unwrap().sequence;
    let nothing_new = admin
        .broker_logs(broker, last_seen, 100, LogLevel::Info)
        .await;
    assert!(nothing_new.unwrap().is_empty());

    let groups = admin.describe_groups().await.unwrap();
    let auditors = groups
        .iter()
        .find(|group| group.group_id.as_str() == "auditors")
        .unwrap();
    assert_eq!(auditors.members.len(), 1);
    assert_eq!(
        auditors.members[0].assigned_partitions,
        [audit_partition.clone()]
    );
    assert_eq!(auditors.committed_offsets[0].offset.value(), 3);

    let allow_unclean_election = TopicSettings {
        unclean_leader_election: Some(true),
        ..TopicSettings::default()
    };
    admin
        .alter_topic(audit.clone(), allow_unclean_election)
        .await
        .unwrap();
    let altered = admin.describe_cluster().await.unwrap().cluster.topics[&audit].clone();
    assert!(altered.configuration.unclean_leader_election);
    let more_partitions = TopicSettings {
        partition_count: Some(5),
        ..TopicSettings::default()
    };
    let refused = admin.alter_topic(audit, more_partitions).await.unwrap_err();
    assert_eq!(refused.error_code(), Some(ErrorCode::InvalidRequest));

    let running_with = admin.broker_configuration(broker).await.unwrap();
    assert_eq!(running_with.effective_settings["broker.id"], "1");
    assert_eq!(
        running_with.effective_settings["storage.sync_on_append"],
        "false"
    );
    assert_eq!(
        running_with.effective_settings["network.accepted_protocols"],
        "binary,json"
    );
    let unusable = "[broker]\nport = not-a-port\n".to_string();
    let rejected = admin
        .write_broker_configuration(broker, unusable)
        .await
        .unwrap_err();
    assert_eq!(rejected.error_code(), Some(ErrorCode::InvalidRequest));
    let for_next_start = "[broker]\nport = 9999\n".to_string();
    admin
        .write_broker_configuration(broker, for_next_start.clone())
        .await
        .unwrap();
    let after_edit = admin.broker_configuration(broker).await.unwrap();
    assert_eq!(after_edit.file_content, Some(for_next_start.clone()));
    assert_eq!(
        after_edit.effective_settings,
        running_with.effective_settings
    );
    let on_disk = std::fs::read_to_string(cluster.broker_configuration_file(1)).unwrap();
    assert_eq!(on_disk, for_next_start);
    cluster.stop().await;
}
