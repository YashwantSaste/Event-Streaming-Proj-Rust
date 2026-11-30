"""Manages topics and inspects the cluster over the wire protocol."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from ..errors import EventStreamError
from .cluster import ClusterClient


class NativeAdmin:
    def __init__(self, cluster: ClusterClient) -> None:
        self._cluster = cluster

    def create_topic(
        self,
        name: str,
        *,
        partition_count: Optional[int] = None,
        replication_factor: Optional[int] = None,
        min_in_sync_replicas: Optional[int] = None,
        unclean_leader_election: Optional[bool] = None,
        segment_max_bytes: Optional[int] = None,
    ) -> None:
        """Anything left out takes the cluster's default."""
        settings = {
            "partition_count": partition_count,
            "replication_factor": replication_factor,
            "min_in_sync_replicas": min_in_sync_replicas,
            "unclean_leader_election": unclean_leader_election,
            "segment_max_bytes": segment_max_bytes,
        }
        self._cluster.ask_controller({"CreateTopic": {"topic": name, "settings": settings}})

    def alter_topic(
        self,
        name: str,
        *,
        min_in_sync_replicas: Optional[int] = None,
        unclean_leader_election: Optional[bool] = None,
        segment_max_bytes: Optional[int] = None,
    ) -> None:
        """Changes the settings that may change while the topic is in use."""
        settings = {
            "partition_count": None,
            "replication_factor": None,
            "min_in_sync_replicas": min_in_sync_replicas,
            "unclean_leader_election": unclean_leader_election,
            "segment_max_bytes": segment_max_bytes,
        }
        self._cluster.ask_controller({"AlterTopic": {"topic": name, "settings": settings}})

    def list_topics(self) -> List[str]:
        return sorted(self._cluster.describe()["cluster"]["topics"])

    def describe_topic(self, name: str) -> Dict[str, Any]:
        """The topic's ``configuration`` and, per partition, its replicas, in-sync replicas and leader."""
        topics = self._cluster.describe()["cluster"]["topics"]
        if name not in topics:
            raise EventStreamError("UnknownTopicOrPartition", f"Topic '{name}' does not exist")
        return topics[name]

    def describe_cluster(self) -> Dict[str, Any]:
        """``controller_id`` and the ``cluster`` with its brokers and topics."""
        return self._cluster.describe()

    def consumer_groups(self) -> List[Dict[str, Any]]:
        answer = self._cluster.ask_controller("DescribeGroups")
        if not isinstance(answer, dict) or "Groups" not in answer:
            raise EventStreamError.unexpected_response(answer)
        return answer["Groups"]
