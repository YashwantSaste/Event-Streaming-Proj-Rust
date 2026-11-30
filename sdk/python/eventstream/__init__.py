"""Client library for the event streaming cluster.

Two ways in, with the same producer and consumer calls:

* ``eventstream.connect(gateway_url, access_token)`` works through the HTTP gateway and
  also reaches health, brokers, logs, configuration and metrics.
* ``eventstream.native.NativeClient(bootstrap_servers)`` talks to the brokers directly.
"""

from . import native
from .errors import EventStreamError
from .gateway import GatewayClient
from .records import NewRecord, Record, RecordMetadata
from .retry import RetryPolicy

connect = GatewayClient

__all__ = [
    "EventStreamError",
    "GatewayClient",
    "NewRecord",
    "Record",
    "RecordMetadata",
    "RetryPolicy",
    "connect",
    "native",
]
