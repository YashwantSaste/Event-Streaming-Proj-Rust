"""Operating and using a cluster through its HTTP gateway."""

from __future__ import annotations

import base64
from typing import Any, Dict, Iterable, Iterator, List, Optional, Sequence

from ..records import BytesOrText, NewRecord, Record, RecordMetadata, as_bytes
from ..retry import RetryPolicy
from .transport import API_PREFIX, HttpTransport, path_segment

JsonObject = Dict[str, Any]
TEXT = "text"
BASE64 = "base64"

# The gateway retries inside the cluster already, so a few attempts on top are enough.
GATEWAY_RETRY_POLICY = RetryPolicy(max_attempts=3, initial_backoff_seconds=0.2)


def _without_unset(settings: JsonObject) -> JsonObject:
    return {name: value for name, value in settings.items() if value is not None}


def _utf8_text(content: bytes) -> str:
    return content.decode("utf-8")


def _base64_text(content: bytes) -> str:
    return base64.b64encode(content).decode("ascii")


def _is_text(content: Optional[bytes]) -> bool:
    try:
        return content is None or content.decode("utf-8") is not None
    except UnicodeDecodeError:
        return False


def _record_to_produce(record: NewRecord) -> JsonObject:
    """Text travels as it is; anything else travels as Base64, key and value alike."""
    key = None if record.key is None else as_bytes(record.key)
    value = as_bytes(record.value)
    travels_as_text = _is_text(key) and _is_text(value)
    encoding, encode = (TEXT, _utf8_text) if travels_as_text else (BASE64, _base64_text)
    return _without_unset(
        {
            "key": None if key is None else encode(key),
            "value": encode(value),
            "encoding": encoding,
            "partition": record.partition,
        }
    )


def _stored_record(view: JsonObject) -> Record:
    decode = base64.b64decode if view["encoding"] == BASE64 else as_bytes
    return Record(
        topic=view["topic"],
        partition=view["partition"],
        offset=view["offset"],
        timestamp_ms=view["timestamp"],
        key=None if view["key"] is None else decode(view["key"]),
        value=decode(view["value"]),
    )


class GatewayAdmin:
    """Topics, brokers, consumer groups, health and metrics. Views are returned as the
    gateway's JSON objects; the HTTP API reference in the README describes their fields."""

    def __init__(self, http: HttpTransport) -> None:
        self._http = http

    def health(self) -> JsonObject:
        return self._http.call("GET", "/health")

    def create_topic(
        self,
        name: str,
        *,
        partition_count: Optional[int] = None,
        replication_factor: Optional[int] = None,
        min_in_sync_replicas: Optional[int] = None,
        unclean_leader_election: Optional[bool] = None,
        segment_max_bytes: Optional[int] = None,
    ) -> JsonObject:
        """Anything left out takes the cluster's default."""
        settings = _without_unset(
            {
                "name": name,
                "partition_count": partition_count,
                "replication_factor": replication_factor,
                "min_in_sync_replicas": min_in_sync_replicas,
                "unclean_leader_election": unclean_leader_election,
                "segment_max_bytes": segment_max_bytes,
            }
        )
        return self._http.call("POST", "/topics", settings)

    def alter_topic(
        self,
        name: str,
        *,
        min_in_sync_replicas: Optional[int] = None,
        unclean_leader_election: Optional[bool] = None,
        segment_max_bytes: Optional[int] = None,
    ) -> JsonObject:
        """Changes the settings that may change while the topic is in use."""
        settings = _without_unset(
            {
                "min_in_sync_replicas": min_in_sync_replicas,
                "unclean_leader_election": unclean_leader_election,
                "segment_max_bytes": segment_max_bytes,
            }
        )
        return self._http.call("PATCH", f"/topics/{path_segment(name)}", settings)

    def list_topics(self) -> List[JsonObject]:
        return self._http.call("GET", "/topics")

    def describe_topic(self, name: str) -> JsonObject:
        return self._http.call("GET", f"/topics/{path_segment(name)}")

    def read_records(
        self,
        topic: str,
        partition: int,
        *,
        offset: int = 0,
        max_records: Optional[int] = None,
        max_wait_ms: Optional[int] = None,
    ) -> List[Record]:
        """Reads one partition from a chosen offset without joining a consumer group."""
        query = {"offset": offset, "max_records": max_records, "max_wait_ms": max_wait_ms}
        path = f"/topics/{path_segment(topic)}/partitions/{partition}/records"
        fetched = self._http.call("GET", path, query=query)
        return [_stored_record(view) for view in fetched["records"]]

    def brokers(self) -> List[JsonObject]:
        return self._http.call("GET", "/brokers")

    def broker_logs(
        self,
        broker_id: int,
        *,
        after_sequence: int = 0,
        max_lines: Optional[int] = None,
        minimum_level: Optional[str] = None,
    ) -> List[JsonObject]:
        """The broker's recent log lines after ``after_sequence``, oldest first."""
        query = {"after": after_sequence, "max_lines": max_lines, "level": minimum_level}
        return self._http.call("GET", f"/brokers/{broker_id}/logs", query=query)

    def broker_configuration(self, broker_id: int) -> JsonObject:
        return self._http.call("GET", f"/brokers/{broker_id}/configuration")

    def write_broker_configuration(self, broker_id: int, file_content: str) -> None:
        """Replaces the broker's configuration file; it takes effect when the broker restarts."""
        self._http.call("PUT", f"/brokers/{broker_id}/configuration", {"content": file_content})

    def consumer_groups(self) -> List[JsonObject]:
        return self._http.call("GET", "/groups")

    def metrics_history(self) -> JsonObject:
        return self._http.call("GET", "/metrics/history")

    def metrics_history_csv(self) -> str:
        return self._http.call_for_text("GET", f"{API_PREFIX}/metrics/history", query={"format": "csv"})

    def prometheus_metrics(self) -> str:
        return self._http.call_for_text("GET", "/metrics")


class GatewayProducer:
    def __init__(self, http: HttpTransport) -> None:
        self._http = http

    def send(
        self,
        topic: str,
        value: BytesOrText,
        key: Optional[BytesOrText] = None,
        partition: Optional[int] = None,
    ) -> RecordMetadata:
        """Returns once the record is stored as safely as the gateway's ``producer.acks`` asks."""
        return self.send_batch(topic, [NewRecord(value, key, partition)])[0]

    def send_batch(self, topic: str, records: Iterable[NewRecord]) -> List[RecordMetadata]:
        """Stores the records and tells where each went, in the order they were given."""
        body = {"records": [_record_to_produce(record) for record in records]}
        produced = self._http.call("POST", f"/topics/{path_segment(topic)}/records", body)
        return [
            RecordMetadata(topic, stored["partition"], stored["offset"])
            for stored in produced["records"]
        ]


class GatewayConsumer:
    """A member of a consumer group, held open by the gateway.

    Delivery is at-least-once: commit after the polled records were processed. The gateway
    closes a consumer that makes no request for ``gateway.consumer_idle_timeout_ms``.
    """

    def __init__(
        self,
        http: HttpTransport,
        group_id: str,
        topics: Sequence[str],
        auto_offset_reset: str,
    ) -> None:
        self._http = http
        membership = {
            "group_id": group_id,
            "topics": list(topics),
            "auto_offset_reset": auto_offset_reset,
        }
        opened = http.call("POST", "/consumers", membership)
        self._path = f"/consumers/{path_segment(opened['consumer_id'])}"

    def poll(self) -> List[Record]:
        """The next records of this member's partitions; empty when none arrived in time."""
        polled = self._http.call("GET", f"{self._path}/records")
        return [_stored_record(view) for view in polled["records"]]

    def commit(self) -> None:
        """Records everything returned by earlier polls as processed."""
        self._http.call("POST", f"{self._path}/offsets", {})

    def close(self) -> None:
        """Leaves the group so its other members take over right away."""
        self._http.call("DELETE", self._path)

    def __iter__(self) -> Iterator[Record]:
        while True:
            yield from self.poll()

    def __enter__(self) -> "GatewayConsumer":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


class GatewayClient:
    """Entry point for everything done through the HTTP gateway."""

    def __init__(
        self,
        gateway_url: str,
        access_token: str,
        *,
        timeout_seconds: float = 30.0,
        retry_policy: RetryPolicy = GATEWAY_RETRY_POLICY,
    ) -> None:
        self._http = HttpTransport(gateway_url, access_token, timeout_seconds, retry_policy)
        self.admin = GatewayAdmin(self._http)

    def producer(self) -> GatewayProducer:
        return GatewayProducer(self._http)

    def consumer(
        self,
        group_id: str,
        topics: Sequence[str],
        *,
        auto_offset_reset: str = "earliest",
    ) -> GatewayConsumer:
        return GatewayConsumer(self._http, group_id, topics, auto_offset_reset)
