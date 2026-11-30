"""Writes records straight to the partition leaders."""

from __future__ import annotations

import itertools
from typing import Dict, Iterable, List, Optional, Tuple

from ..errors import EventStreamError
from ..records import BytesOrText, NewRecord, RecordMetadata, as_bytes
from .cluster import ClusterClient, topic_partition_message

ACKNOWLEDGEMENTS = {"all": "AllInSyncReplicas", "leader": "Leader"}

FNV_OFFSET_BASIS = 0x811C9DC5
FNV_PRIME = 0x01000193


def stable_key_hash(key: bytes) -> int:
    """FNV-1a, the same hash every client of the cluster uses, so that a key reaches the
    same partition whichever client produced it."""
    hashed = FNV_OFFSET_BASIS
    for byte in key:
        hashed = ((hashed ^ byte) * FNV_PRIME) % 2**32
    return hashed


class NativeProducer:
    def __init__(
        self,
        cluster: ClusterClient,
        acks: str = "all",
        replication_timeout_seconds: float = 5.0,
    ) -> None:
        """``acks="all"`` waits for every in-sync replica, so a record survives the loss of
        the leader; ``acks="leader"`` is faster and can lose the record if the leader fails."""
        if acks not in ACKNOWLEDGEMENTS:
            raise EventStreamError("InvalidRequest", f"acks must be 'all' or 'leader', not '{acks}'")
        self._cluster = cluster
        self._acknowledgement = ACKNOWLEDGEMENTS[acks]
        self._replication_timeout_seconds = replication_timeout_seconds
        self._keyless_rotation = itertools.count()

    def send(
        self,
        topic: str,
        value: BytesOrText,
        key: Optional[BytesOrText] = None,
        partition: Optional[int] = None,
    ) -> RecordMetadata:
        return self.send_batch(topic, [NewRecord(value, key, partition)])[0]

    def send_batch(self, topic: str, records: Iterable[NewRecord]) -> List[RecordMetadata]:
        """Stores the records and tells where each went, in the order they were given.
        Records of one partition are stored in that order."""
        partition_count = self._cluster.partition_count(topic)
        positions_by_partition: Dict[int, List[int]] = {}
        messages_by_partition: Dict[int, List[dict]] = {}
        for position, record in enumerate(records):
            partition, message = self._routed(record, partition_count)
            positions_by_partition.setdefault(partition, []).append(position)
            messages_by_partition.setdefault(partition, []).append(message)

        stored: Dict[int, RecordMetadata] = {}
        for partition, messages in messages_by_partition.items():
            base_offset = self._store(topic, partition, messages)
            for index, position in enumerate(positions_by_partition[partition]):
                stored[position] = RecordMetadata(topic, partition, base_offset + index)
        return [stored[position] for position in sorted(stored)]

    def _routed(self, record: NewRecord, partition_count: int) -> Tuple[int, dict]:
        key = None if record.key is None else as_bytes(record.key)
        # Bytes travel as arrays of numbers in the JSON wire protocol.
        message = {"key": None if key is None else list(key), "payload": list(as_bytes(record.value))}
        if record.partition is not None:
            return record.partition, message
        if key is not None:
            return stable_key_hash(key) % partition_count, message
        return next(self._keyless_rotation) % partition_count, message

    def _store(self, topic: str, partition: int, messages: List[dict]) -> int:
        request = {
            "Produce": {
                "partition": topic_partition_message((topic, partition)),
                "records": messages,
                "acknowledgement": self._acknowledgement,
                "replication_timeout_ms": int(self._replication_timeout_seconds * 1000),
            }
        }
        produced = self._cluster.ask_partition_leader(
            (topic, partition), request, "Produce", self._replication_timeout_seconds
        )
        return produced["base_offset"]
