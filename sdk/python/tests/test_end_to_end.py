"""Runs both clients against a live cluster and gateway.

Set these before running, otherwise the tests are skipped:

    EVENTSTREAM_GATEWAY_URL        for example http://127.0.0.1:8080
    EVENTSTREAM_ACCESS_TOKEN       the gateway's access token
    EVENTSTREAM_BOOTSTRAP_SERVERS  for example 127.0.0.1:9092
"""

import os
import secrets
import time
import unittest

import eventstream
from eventstream import EventStreamError, NewRecord
from eventstream.native import NativeClient

GATEWAY_URL = os.environ.get("EVENTSTREAM_GATEWAY_URL")
ACCESS_TOKEN = os.environ.get("EVENTSTREAM_ACCESS_TOKEN")
BOOTSTRAP_SERVERS = os.environ.get("EVENTSTREAM_BOOTSTRAP_SERVERS")
PATIENCE_SECONDS = 20


def unique_name(purpose: str) -> str:
    """Topics cannot be deleted, so every run uses its own."""
    return f"py-{purpose}-{secrets.token_hex(4)}"


def polled_until(consumer, record_count: int):
    records = []
    give_up_at = time.monotonic() + PATIENCE_SECONDS
    while len(records) < record_count:
        if time.monotonic() > give_up_at:
            raise AssertionError(f"Received only {len(records)} of {record_count} records")
        records += consumer.poll()
    return records


def eventually(expectation: str, check):
    give_up_at = time.monotonic() + PATIENCE_SECONDS
    while True:
        outcome = check()
        if outcome:
            return outcome
        if time.monotonic() > give_up_at:
            raise AssertionError(f"Gave up waiting until {expectation}")
        time.sleep(0.2)


@unittest.skipUnless(GATEWAY_URL and ACCESS_TOKEN, "no gateway to test against")
class GatewayClientTest(unittest.TestCase):
    def setUp(self):
        self.client = eventstream.connect(GATEWAY_URL, ACCESS_TOKEN)
        self.admin = self.client.admin

    def test_a_wrong_access_token_is_refused(self):
        intruder = eventstream.connect(GATEWAY_URL, "not-the-token")

        with self.assertRaises(EventStreamError) as refusal:
            intruder.admin.health()

        self.assertEqual(refusal.exception.code, "Unauthorized")
        self.assertEqual(refusal.exception.http_status, 401)

    def test_topics_are_created_changed_and_described(self):
        topic = unique_name("topics")

        created = self.admin.create_topic(topic, partition_count=3)
        self.assertEqual(created["partition_count"], 3)
        with self.assertRaises(EventStreamError) as duplicate:
            self.admin.create_topic(topic)
        self.assertEqual(duplicate.exception.code, "TopicAlreadyExists")

        changed = self.admin.alter_topic(topic, segment_max_bytes=8192)
        self.assertEqual(changed["segment_max_bytes"], 8192)
        self.assertEqual(self.admin.describe_topic(topic)["segment_max_bytes"], 8192)
        self.assertIn(topic, [each["name"] for each in self.admin.list_topics()])

    def test_records_are_produced_and_consumed_by_a_group(self):
        topic, group = unique_name("orders"), unique_name("group")
        self.admin.create_topic(topic, partition_count=3)
        producer = self.client.producer()

        first = producer.send(topic, "placed", key="customer-7")
        second = producer.send(topic, b"\x00\xff", key="customer-7")
        rest = producer.send_batch(topic, [NewRecord(f"event-{n}") for n in range(4)])
        self.assertEqual(second.partition, first.partition)
        self.assertEqual(second.offset, first.offset + 1)
        self.assertEqual(len(rest), 4)

        with self.client.consumer(group, [topic]) as consumer:
            records = polled_until(consumer, 6)
            consumer.commit()
        values = {record.value for record in records}
        self.assertEqual(values, {b"placed", b"\x00\xff", *(f"event-{n}".encode() for n in range(4))})
        keyed = [record for record in records if record.key is not None]
        self.assertEqual({record.key_text for record in keyed}, {"customer-7"})

        def nothing_left_to_read():
            described = [each for each in self.admin.consumer_groups() if each["group_id"] == group]
            return described and described[0]["total_lag"] == 0

        eventually("the commit shows as no lag", nothing_left_to_read)
        browsed = self.admin.read_records(topic, first.partition, offset=first.offset)
        self.assertEqual([record.value for record in browsed[:2]], [b"placed", b"\x00\xff"])

    def test_the_cluster_is_inspected(self):
        health = self.admin.health()
        self.assertIn(health["status"], ("healthy", "degraded", "unavailable"))
        brokers = self.admin.brokers()
        self.assertGreaterEqual(len(brokers), 1)
        broker_id = brokers[0]["id"]

        self.assertIsInstance(self.admin.broker_logs(broker_id, minimum_level="INFO"), list)
        configuration = self.admin.broker_configuration(broker_id)
        self.assertEqual(configuration["effective_settings"]["broker.id"], str(broker_id))
        self.assertIn("samples", self.admin.metrics_history())
        self.assertTrue(self.admin.metrics_history_csv().startswith("timestamp_ms,"))
        self.assertIn("eventstream_brokers_alive", self.admin.prometheus_metrics())

        with self.assertRaises(EventStreamError) as unknown_broker:
            self.admin.broker_logs(4242)
        self.assertEqual(unknown_broker.exception.http_status, 404)


@unittest.skipUnless(BOOTSTRAP_SERVERS, "no brokers to test against")
class NativeClientTest(unittest.TestCase):
    def setUp(self):
        self.client = NativeClient(BOOTSTRAP_SERVERS)
        self.addCleanup(self.client.close)
        self.admin = self.client.admin

    def test_topics_are_created_changed_and_described(self):
        topic = unique_name("native-topics")

        self.admin.create_topic(topic, partition_count=2)
        with self.assertRaises(EventStreamError) as duplicate:
            self.admin.create_topic(topic)
        self.assertEqual(duplicate.exception.code, "TopicAlreadyExists")
        self.admin.alter_topic(topic, segment_max_bytes=8192)

        def change_reached_the_brokers():
            configuration = self.admin.describe_topic(topic)["configuration"]
            return configuration["segment_max_bytes"] == 8192

        eventually("the changed setting shows", change_reached_the_brokers)
        self.assertIn(topic, self.admin.list_topics())
        self.assertIsNotNone(self.admin.describe_cluster()["controller_id"])

    def test_a_missing_topic_is_reported_rather_than_waited_for_forever(self):
        with self.assertRaises(EventStreamError) as missing:
            self.client.producer().send(unique_name("missing"), "lost")

        self.assertEqual(missing.exception.code, "UnknownTopicOrPartition")

    def test_records_are_produced_and_consumed_by_a_group(self):
        topic, group = unique_name("native-orders"), unique_name("native-group")
        self.admin.create_topic(topic, partition_count=3)
        producer = self.client.producer()

        keyed = [producer.send(topic, f"order-{n}", key="customer-7") for n in range(3)]
        binary = producer.send(topic, b"\x00\xff\xfe")
        batch = producer.send_batch(topic, [NewRecord(f"event-{n}", key=f"k{n}") for n in range(5)])
        self.assertEqual({stored.partition for stored in keyed}, {keyed[0].partition})
        self.assertEqual([stored.offset for stored in keyed], [keyed[0].offset + n for n in range(3)])
        self.assertEqual(len(batch), 5)

        consumer = self.client.consumer(group, [topic])
        records = polled_until(consumer, 9)
        consumer.commit()
        consumer.close()

        in_keyed_partition = [record.text for record in records if record.key == b"customer-7"]
        self.assertEqual(in_keyed_partition, ["order-0", "order-1", "order-2"])
        self.assertIn(b"\x00\xff\xfe", [record.value for record in records])
        self.assertTrue(binary.offset >= 0)

        committed = [each for each in self.admin.consumer_groups() if each["group_id"] == group]
        committed_total = sum(each["offset"] for each in committed[0]["committed_offsets"])
        self.assertEqual(committed_total, 9)

        # A new member of the same group continues after the commit instead of starting over.
        producer.send(topic, "after-the-commit", key="customer-7")
        successor = self.client.consumer(group, [topic])
        self.addCleanup(successor.close)
        self.assertEqual([record.text for record in polled_until(successor, 1)], ["after-the-commit"])


@unittest.skipUnless(GATEWAY_URL and ACCESS_TOKEN and BOOTSTRAP_SERVERS, "needs gateway and brokers")
class ClientsAgreeTest(unittest.TestCase):
    def test_a_key_reaches_the_same_partition_through_either_client(self):
        gateway = eventstream.connect(GATEWAY_URL, ACCESS_TOKEN)
        native = NativeClient(BOOTSTRAP_SERVERS)
        self.addCleanup(native.close)
        topic = unique_name("agree")
        gateway.admin.create_topic(topic, partition_count=8)

        for key in ("customer-1", "customer-2", "customer-42", "ünïcödé"):
            through_gateway = gateway.producer().send(topic, "from the gateway", key=key)
            through_native = native.producer().send(topic, "from the native client", key=key)
            self.assertEqual(through_native.partition, through_gateway.partition, key)

        written_natively = gateway.admin.read_records(topic, through_native.partition)
        self.assertIn(b"from the native client", [record.value for record in written_natively])


if __name__ == "__main__":
    unittest.main()
