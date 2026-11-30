"""Routes requests to the right broker and hides leader changes behind retries."""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Tuple, Union

from ..errors import EventStreamError
from ..retry import RetryPolicy
from .wire import BrokerConnection

TopicPartition = Tuple[str, int]


def topic_partition_message(partition: TopicPartition) -> Dict[str, Any]:
    topic, partition_id = partition
    return {"topic": topic, "partition_id": partition_id}


def topic_partition_of(message: Dict[str, Any]) -> TopicPartition:
    return (message["topic"], message["partition_id"])


@dataclass(frozen=True)
class ConnectionSettings:
    connect_timeout_seconds: float = 3.0
    request_timeout_seconds: float = 10.0
    max_frame_bytes: int = 16 * 1024 * 1024
    metadata_max_age_seconds: float = 30.0
    retry_policy: RetryPolicy = field(default_factory=RetryPolicy)


class ClusterClient:
    def __init__(
        self,
        bootstrap_servers: Union[str, Sequence[str]],
        settings: Optional[ConnectionSettings] = None,
    ) -> None:
        if isinstance(bootstrap_servers, str):
            bootstrap_servers = [server.strip() for server in bootstrap_servers.split(",")]
        self._bootstrap_servers = [server for server in bootstrap_servers if server]
        self._settings = settings or ConnectionSettings()
        self._connections: Dict[str, BrokerConnection] = {}
        self._cluster: Optional[Dict[str, Any]] = None
        self._cluster_fetched_at = 0.0
        self._broker_rotation = 0
        self._guard = threading.Lock()

    def with_own_connections(self) -> "ClusterClient":
        """For work that must not wait behind this client's requests, such as heartbeats."""
        return ClusterClient(self._bootstrap_servers, self._settings)

    def describe(self) -> Dict[str, Any]:
        """The active controller and the cluster's brokers, topics and partition leaders, as of now."""
        description = self._ask_any_broker("Metadata", "Metadata")
        with self._guard:
            self._cluster = description["cluster"]
            self._cluster_fetched_at = time.monotonic()
        return description

    def cluster(self) -> Dict[str, Any]:
        with self._guard:
            age = time.monotonic() - self._cluster_fetched_at
            if self._cluster is not None and age < self._settings.metadata_max_age_seconds:
                return self._cluster
        return self.describe()["cluster"]

    def partition_count(self, topic: str) -> int:
        def known_partition_count() -> int:
            topics = self.cluster()["topics"]
            if topic not in topics:
                raise EventStreamError(
                    "UnknownTopicOrPartition", f"Topic '{topic}' does not exist", is_retriable=True
                )
            return topics[topic]["configuration"]["partition_count"]

        return self._retrying(known_partition_count)

    def ask_partition_leader(
        self,
        partition: TopicPartition,
        payload: Any,
        answer_kind: str,
        broker_wait_seconds: float = 0.0,
    ) -> Any:
        def ask_current_leader() -> Any:
            leader = self._connection_to(self._leader_address(partition))
            return leader.ask(payload, answer_kind, broker_wait_seconds)

        return self._retrying(ask_current_leader)

    def ask_controller(self, request: Any) -> Any:
        """Any broker accepts controller requests and relays them to the active controller."""
        payload = {"Controller": {"request": request, "forwarded_by": None}}
        return self._retrying(lambda: self._ask_any_broker(payload, "Controller"))

    def close(self) -> None:
        with self._guard:
            connections, self._connections = list(self._connections.values()), {}
        for connection in connections:
            connection.close()

    def _retrying(self, attempt: Any) -> Any:
        # Most retriable failures mean leadership moved, so look again before retrying.
        return self._settings.retry_policy.run(attempt, before_retry=self._refresh_quietly)

    def _refresh_quietly(self) -> None:
        try:
            self.describe()
        except EventStreamError:
            pass

    def _ask_any_broker(self, payload: Any, answer_kind: str) -> Any:
        """Asks one broker after another until one gives a definite answer. A broker that is
        unreachable, restarting or cut off from the controller says nothing about the cluster."""
        last_failure = EventStreamError.unreachable("No broker is configured to connect to")
        for address in self._brokers_to_try():
            try:
                return self._connection_to(address).ask(payload, answer_kind)
            except EventStreamError as failure:
                if not failure.is_retriable:
                    raise
                last_failure = failure
        raise last_failure

    def _brokers_to_try(self) -> List[str]:
        """Known live brokers first, then the bootstrap servers, starting at a different one each time."""
        with self._guard:
            known_brokers = (self._cluster or {}).get("brokers", {}).values()
            brokers = [broker["address"] for broker in known_brokers if broker["is_alive"]]
            brokers += [server for server in self._bootstrap_servers if server not in brokers]
            self._broker_rotation += 1
            first = self._broker_rotation % len(brokers) if brokers else 0
        return brokers[first:] + brokers[:first]

    def _leader_address(self, partition: TopicPartition) -> str:
        topic, partition_id = partition
        cluster = self.cluster()
        partitions = cluster["topics"].get(topic, {}).get("partitions", [])
        if partition_id >= len(partitions):
            raise EventStreamError(
                "UnknownTopicOrPartition",
                f"Partition {topic}-{partition_id} does not exist",
                is_retriable=True,
            )
        leader = partitions[partition_id]["leader"]
        # JSON object keys are text, so broker ids arrive as text in the brokers map.
        leader_broker = cluster["brokers"].get(str(leader))
        if leader is None or leader_broker is None:
            raise EventStreamError(
                "NotLeaderForPartition",
                f"Partition {topic}-{partition_id} currently has no leader",
                is_retriable=True,
            )
        return leader_broker["address"]

    def _connection_to(self, address: str) -> BrokerConnection:
        with self._guard:
            if address not in self._connections:
                self._connections[address] = BrokerConnection(
                    address,
                    self._settings.connect_timeout_seconds,
                    self._settings.request_timeout_seconds,
                    self._settings.max_frame_bytes,
                )
            return self._connections[address]
