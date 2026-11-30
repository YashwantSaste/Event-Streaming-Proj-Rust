"""Reads records as a member of a consumer group, straight from the partition leaders."""

from __future__ import annotations

import secrets
import threading
import time
from dataclasses import dataclass
from typing import Any, Dict, Iterator, List, Optional, Sequence

from ..errors import EventStreamError
from ..records import Record
from .cluster import ClusterClient, TopicPartition, topic_partition_message, topic_partition_of

OFFSET_RESETS = ("earliest", "latest")


@dataclass(frozen=True)
class ConsumerSettings:
    auto_offset_reset: str = "earliest"
    session_timeout_seconds: float = 10.0
    heartbeat_interval_seconds: float = 1.0
    fetch_max_records: int = 500
    fetch_max_bytes: int = 1024 * 1024
    fetch_max_wait_seconds: float = 0.5


@dataclass(frozen=True)
class GroupMembership:
    """What this consumer owns; a new generation means the group was rebalanced."""

    generation: int
    assigned_partitions: List[TopicPartition]


class GroupSession:
    """One consumer's membership of a group, kept alive by heartbeats in the background."""

    def __init__(
        self,
        cluster: ClusterClient,
        group_id: str,
        topics: Sequence[str],
        settings: ConsumerSettings,
    ) -> None:
        # Heartbeats get their own connections so a long poll never delays them.
        self._cluster = cluster.with_own_connections()
        self.member = {"group_id": group_id, "member_id": f"consumer-{secrets.token_hex(8)}"}
        self._join_request = {
            "JoinGroup": {
                "member": self.member,
                "topics": list(topics),
                "session_timeout_ms": int(settings.session_timeout_seconds * 1000),
            }
        }
        self._heartbeat_interval_seconds = settings.heartbeat_interval_seconds
        self._membership = self._request_membership(self._join_request)
        self._guard = threading.Lock()
        self._left = threading.Event()
        threading.Thread(target=self._keep_membership_alive, daemon=True).start()

    def membership(self) -> GroupMembership:
        with self._guard:
            return self._membership

    def leave(self) -> None:
        """Hands this consumer's partitions back immediately instead of after the session timeout."""
        self._left.set()
        try:
            self._cluster.ask_controller({"LeaveGroup": self.member})
        finally:
            self._cluster.close()

    def _keep_membership_alive(self) -> None:
        while not self._left.wait(self._heartbeat_interval_seconds):
            try:
                current = self._heartbeat_or_rejoin()
            except EventStreamError:
                continue
            with self._guard:
                self._membership = current

    def _heartbeat_or_rejoin(self) -> GroupMembership:
        try:
            return self._request_membership({"GroupHeartbeat": self.member})
        except EventStreamError as refusal:
            if refusal.code != "UnknownGroupMember":
                raise
            return self._request_membership(self._join_request)

    def _request_membership(self, request: Dict[str, Any]) -> GroupMembership:
        answer = self._cluster.ask_controller(request)
        if not isinstance(answer, dict) or "GroupMembership" not in answer:
            raise EventStreamError.unexpected_response(answer)
        membership = answer["GroupMembership"]
        assigned = [topic_partition_of(each) for each in membership["assigned_partitions"]]
        return GroupMembership(membership["generation"], assigned)


class NativeConsumer:
    """Delivery is at-least-once: commit only after the polled records were processed.

    During a rebalance a partition can briefly be read by its old and its new owner; commits
    from the old owner are rejected once the group has moved to a new generation.
    """

    def __init__(
        self,
        cluster: ClusterClient,
        group_id: str,
        topics: Sequence[str],
        settings: Optional[ConsumerSettings] = None,
    ) -> None:
        self._settings = settings or ConsumerSettings()
        if self._settings.auto_offset_reset not in OFFSET_RESETS:
            raise EventStreamError(
                "InvalidRequest", f"auto_offset_reset must be one of {OFFSET_RESETS}"
            )
        self._cluster = cluster
        self._group_id = group_id
        self._session = GroupSession(cluster, group_id, topics, self._settings)
        self._adopted_generation: Optional[int] = None
        self._assigned_partitions: List[TopicPartition] = []
        # The next offset to read from each partition, and therefore the offset a commit stores.
        self._positions: Dict[TopicPartition, int] = {}

    def assigned_partitions(self) -> List[TopicPartition]:
        self._adopt_latest_assignment()
        return list(self._assigned_partitions)

    def poll(self) -> List[Record]:
        """Returns as soon as any assigned partition has records, or empty after ``fetch_max_wait``."""
        self._adopt_latest_assignment()
        self._resolve_missing_positions()
        if not self._assigned_partitions:
            time.sleep(self._settings.fetch_max_wait_seconds)
            return []

        records = self._fetch_assigned_partitions(wait_per_partition_seconds=0.0)
        if not records:
            # Partitions are asked one after another, so they share the waiting time.
            shared_wait = self._settings.fetch_max_wait_seconds / len(self._assigned_partitions)
            records = self._fetch_assigned_partitions(wait_per_partition_seconds=shared_wait)
        return records

    def commit(self) -> None:
        """Stores the current positions as the group's committed offsets."""
        offsets = [
            {"partition": topic_partition_message(partition), "offset": self._positions[partition]}
            for partition in self._assigned_partitions
            if partition in self._positions
        ]
        if not offsets:
            return
        committed_by = {
            "member_id": self._session.member["member_id"],
            "generation": self._adopted_generation,
        }
        request = {"group_id": self._group_id, "committed_by": committed_by, "offsets": offsets}
        self._cluster.ask_controller({"CommitOffsets": request})

    def close(self) -> None:
        """Leaves the group so its other members take over this consumer's partitions right away."""
        self._session.leave()

    def __iter__(self) -> Iterator[Record]:
        while True:
            yield from self.poll()

    def __enter__(self) -> "NativeConsumer":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _adopt_latest_assignment(self) -> None:
        membership = self._session.membership()
        if membership.generation == self._adopted_generation:
            return
        self._assigned_partitions = membership.assigned_partitions
        self._adopted_generation = membership.generation
        self._positions = {
            partition: position
            for partition, position in self._positions.items()
            if partition in membership.assigned_partitions
        }

    def _resolve_missing_positions(self) -> None:
        without_position = [
            partition for partition in self._assigned_partitions if partition not in self._positions
        ]
        if not without_position:
            return
        request = {
            "group_id": self._group_id,
            "partitions": [topic_partition_message(partition) for partition in without_position],
        }
        answer = self._cluster.ask_controller({"FetchCommittedOffsets": request})
        if not isinstance(answer, dict) or "CommittedOffsets" not in answer:
            raise EventStreamError.unexpected_response(answer)
        committed = {
            topic_partition_of(each["partition"]): each["offset"]
            for each in answer["CommittedOffsets"]
        }
        for partition in without_position:
            if partition in committed:
                self._positions[partition] = committed[partition]
            else:
                self._positions[partition] = self._reset_offset(partition)

    def _reset_offset(self, partition: TopicPartition) -> int:
        request = {"ListOffsets": {"partition": topic_partition_message(partition)}}
        offsets = self._cluster.ask_partition_leader(partition, request, "ListOffsets")
        return offsets[self._settings.auto_offset_reset]

    def _fetch_assigned_partitions(self, wait_per_partition_seconds: float) -> List[Record]:
        records: List[Record] = []
        reachable_partitions = 0
        last_failure: Optional[EventStreamError] = None

        for partition in self._assigned_partitions:
            try:
                fetched = self._fetch(partition, wait_per_partition_seconds)
            except EventStreamError as failure:
                if failure.code != "OffsetOutOfRange":
                    last_failure = failure
                    continue
                self._positions[partition] = self._reset_offset(partition)
                fetched = []
            reachable_partitions += 1
            if fetched:
                self._positions[partition] = fetched[-1].offset + 1
                records += fetched
                if wait_per_partition_seconds > 0:
                    break

        # One unavailable partition must not stop the consumer from reading the others.
        if last_failure is not None and reachable_partitions == 0:
            raise last_failure
        return records

    def _fetch(self, partition: TopicPartition, wait_seconds: float) -> List[Record]:
        request = {
            "Fetch": {
                "partition": topic_partition_message(partition),
                "offset": self._positions[partition],
                "max_records": self._settings.fetch_max_records,
                "max_bytes": self._settings.fetch_max_bytes,
                "max_wait_ms": int(wait_seconds * 1000),
            }
        }
        fetched = self._cluster.ask_partition_leader(partition, request, "Fetch", wait_seconds)
        topic, partition_id = partition
        return [
            Record(
                topic=topic,
                partition=partition_id,
                offset=stored["offset"],
                timestamp_ms=stored["timestamp"],
                key=None if stored["key"] is None else bytes(stored["key"]),
                value=bytes(stored["payload"]),
            )
            for stored in fetched["records"]
        ]
