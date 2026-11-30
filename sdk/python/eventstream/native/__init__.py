"""The client that speaks the cluster's own wire protocol, without a gateway in between.

It connects to the brokers directly, so they must accept the ``json`` wire protocol
(``network.accepted_protocols``, accepted by default) and run the release this library
was written for.
"""

from __future__ import annotations

from typing import Optional, Sequence, Union

from .admin import NativeAdmin
from .cluster import ClusterClient, ConnectionSettings
from .consumer import ConsumerSettings, NativeConsumer
from .producer import NativeProducer

__all__ = [
    "ConnectionSettings",
    "ConsumerSettings",
    "NativeAdmin",
    "NativeClient",
    "NativeConsumer",
    "NativeProducer",
]


class NativeClient:
    """Entry point for everything done directly against the brokers."""

    def __init__(
        self,
        bootstrap_servers: Union[str, Sequence[str]],
        settings: Optional[ConnectionSettings] = None,
    ) -> None:
        """One reachable broker is enough; the rest of the cluster is discovered from it."""
        self._cluster = ClusterClient(bootstrap_servers, settings)
        self.admin = NativeAdmin(self._cluster)

    def producer(
        self, *, acks: str = "all", replication_timeout_seconds: float = 5.0
    ) -> NativeProducer:
        return NativeProducer(self._cluster, acks, replication_timeout_seconds)

    def consumer(
        self,
        group_id: str,
        topics: Sequence[str],
        settings: Optional[ConsumerSettings] = None,
    ) -> NativeConsumer:
        return NativeConsumer(self._cluster, group_id, topics, settings)

    def close(self) -> None:
        self._cluster.close()

    def __enter__(self) -> "NativeClient":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()
