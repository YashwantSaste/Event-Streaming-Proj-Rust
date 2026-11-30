"""Checks that need no cluster."""

import unittest

from eventstream import EventStreamError, NewRecord, RetryPolicy
from eventstream.gateway.client import _record_to_produce, _stored_record
from eventstream.native.producer import stable_key_hash


class KeyHashTest(unittest.TestCase):
    def test_keys_hash_like_the_published_fnv1a_vectors_the_rust_producer_follows(self):
        self.assertEqual(stable_key_hash(b""), 0x811C9DC5)
        self.assertEqual(stable_key_hash(b"a"), 0xE40C292C)
        self.assertEqual(stable_key_hash(b"foobar"), 0xBF9CF968)


class RecordEncodingTest(unittest.TestCase):
    def test_text_travels_as_text_and_other_bytes_as_base64(self):
        text = _record_to_produce(NewRecord("placed", key="customer-7", partition=2))
        binary = _record_to_produce(NewRecord(b"\x00\xff", key="customer-7"))

        self.assertEqual(
            text, {"key": "customer-7", "value": "placed", "encoding": "text", "partition": 2}
        )
        self.assertEqual(
            binary, {"key": "Y3VzdG9tZXItNw==", "value": "AP8=", "encoding": "base64"}
        )

    def test_a_stored_record_is_given_back_as_the_bytes_that_were_produced(self):
        view = {"topic": "orders", "partition": 0, "offset": 4, "timestamp": 17}
        binary = _stored_record({**view, "key": None, "value": "AP8=", "encoding": "base64"})
        text = _stored_record({**view, "key": "k", "value": "placed", "encoding": "text"})

        self.assertEqual(binary.value, b"\x00\xff")
        self.assertIsNone(binary.key)
        self.assertEqual((text.key_text, text.text), ("k", "placed"))


class RetryPolicyTest(unittest.TestCase):
    QUICK = RetryPolicy(max_attempts=5, initial_backoff_seconds=0.001, max_backoff_seconds=0.002)

    def attempts_until_given_up(self, error: EventStreamError) -> int:
        attempts = []

        def failing_attempt():
            attempts.append(1)
            raise error

        with self.assertRaises(EventStreamError):
            self.QUICK.run(failing_attempt)
        return len(attempts)

    def test_only_retriable_failures_are_tried_again(self):
        moving_leader = EventStreamError("NotLeaderForPartition", "moving", is_retriable=True)
        duplicate = EventStreamError("TopicAlreadyExists", "exists")
        unknown_topic = EventStreamError("UnknownTopicOrPartition", "missing", is_retriable=True)

        self.assertEqual(self.attempts_until_given_up(moving_leader), 5)
        self.assertEqual(self.attempts_until_given_up(duplicate), 1)
        # A topic that stays unknown does not exist; waiting the full policy would not help.
        self.assertEqual(self.attempts_until_given_up(unknown_topic), 4)

    def test_the_pause_doubles_up_to_its_limit(self):
        policy = RetryPolicy(initial_backoff_seconds=0.1, max_backoff_seconds=0.5)

        pauses = [policy.backoff_after(failed_attempts) for failed_attempts in (1, 2, 3, 4)]

        self.assertEqual(pauses, [0.1, 0.2, 0.4, 0.5])


if __name__ == "__main__":
    unittest.main()
