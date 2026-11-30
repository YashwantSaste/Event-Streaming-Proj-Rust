"""The one error every client call raises."""

from __future__ import annotations

from typing import Optional

# Failures the cluster recovers from by itself, typically once a new leader is elected.
RETRIABLE_BROKER_CODES = frozenset(
    {
        "UnknownTopicOrPartition",
        "NotLeaderForPartition",
        "NotController",
        "BrokerNotReady",
        "NotEnoughInSyncReplicas",
        "FencedLeaderEpoch",
        "RequestTimedOut",
    }
)

UNREACHABLE = "Unreachable"
UNEXPECTED_RESPONSE = "UnexpectedResponse"


class EventStreamError(Exception):
    """A request the cluster or the gateway did not fulfil.

    ``code`` names the reason (for example ``TopicAlreadyExists``); ``is_retriable`` tells
    whether the same request can succeed later.
    """

    def __init__(
        self,
        code: str,
        message: str,
        *,
        is_retriable: bool = False,
        http_status: Optional[int] = None,
    ) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.is_retriable = is_retriable
        self.http_status = http_status

    @classmethod
    def unreachable(cls, message: str) -> "EventStreamError":
        return cls(UNREACHABLE, message, is_retriable=True)

    @classmethod
    def unexpected_response(cls, response: object) -> "EventStreamError":
        return cls(UNEXPECTED_RESPONSE, f"Unexpected response: {response!r}")
