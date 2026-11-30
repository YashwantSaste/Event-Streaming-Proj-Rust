"""One connection to one broker, speaking the cluster's ``json`` wire protocol.

A connection opens with a handshake that names the protocol; after it, every message is a
frame: a four-byte big-endian length followed by a JSON document.
"""

from __future__ import annotations

import json
import socket
import struct
import threading
from typing import Any, Optional

from ..errors import RETRIABLE_BROKER_CODES, EventStreamError

PREAMBLE_MAGIC = b"ESP"
# Must equal MESSAGE_SCHEMA_VERSION of the brokers' release
# (common/src/network/protocol_handshake.rs); brokers turn away any other version.
MESSAGE_SCHEMA_VERSION = 2
PROTOCOL_NAME = b"json"

HANDSHAKE_ACCEPTED = 0
HANDSHAKE_INCOMPATIBLE_SCHEMA = 2
FRAME_LENGTH = struct.Struct(">I")
ERROR_KIND = "Error"


class BrokerConnection:
    """Sends one request at a time and waits for its answer; safe to share between threads."""

    def __init__(
        self,
        address: str,
        connect_timeout_seconds: float,
        request_timeout_seconds: float,
        max_frame_bytes: int,
    ) -> None:
        self._address = address
        self._connect_timeout_seconds = connect_timeout_seconds
        self._request_timeout_seconds = request_timeout_seconds
        self._max_frame_bytes = max_frame_bytes
        self._socket: Optional[socket.socket] = None
        self._next_correlation_id = 0
        self._one_request_at_a_time = threading.Lock()

    def ask(self, payload: Any, answer_kind: str, broker_wait_seconds: float = 0.0) -> Any:
        """Returns the content of the ``answer_kind`` answer, and raises what the broker refuses.

        ``broker_wait_seconds`` is how long the broker itself may hold the request (a long
        poll or a replication wait) on top of the normal request timeout.
        """
        with self._one_request_at_a_time:
            try:
                answer = self._exchange(payload, broker_wait_seconds)
            except (OSError, ValueError) as failure:
                self._drop_socket()
                raise EventStreamError.unreachable(
                    f"Lost the connection to broker {self._address}: {failure}"
                ) from None

        if isinstance(answer, dict) and ERROR_KIND in answer:
            refusal = answer[ERROR_KIND]
            raise EventStreamError(
                refusal["code"],
                refusal["message"],
                is_retriable=refusal["code"] in RETRIABLE_BROKER_CODES,
            )
        if isinstance(answer, dict) and answer_kind in answer:
            return answer[answer_kind]
        raise EventStreamError.unexpected_response(answer)

    def close(self) -> None:
        with self._one_request_at_a_time:
            self._drop_socket()

    def _exchange(self, payload: Any, broker_wait_seconds: float) -> Any:
        connected = self._connected_socket()
        connected.settimeout(self._request_timeout_seconds + broker_wait_seconds)
        self._next_correlation_id = (self._next_correlation_id + 1) % 2**32
        request = {"correlation_id": self._next_correlation_id, "payload": payload}
        document = json.dumps(request, separators=(",", ":")).encode("utf-8")
        connected.sendall(FRAME_LENGTH.pack(len(document)) + document)

        (answer_length,) = FRAME_LENGTH.unpack(self._receive_exactly(connected, FRAME_LENGTH.size))
        if answer_length > self._max_frame_bytes:
            raise ValueError(f"an answer of {answer_length} bytes exceeds the frame limit")
        answer = json.loads(self._receive_exactly(connected, answer_length))
        if answer["correlation_id"] != request["correlation_id"]:
            raise ValueError("the answer belongs to another request")
        return answer["payload"]

    def _connected_socket(self) -> socket.socket:
        if self._socket is None:
            host, _, port = self._address.rpartition(":")
            connecting = socket.create_connection(
                (host, int(port)), timeout=self._connect_timeout_seconds
            )
            try:
                connecting.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                self._propose_protocol(connecting)
            except BaseException:
                connecting.close()
                raise
            self._socket = connecting
        return self._socket

    def _propose_protocol(self, connecting: socket.socket) -> None:
        preamble = PREAMBLE_MAGIC + bytes([MESSAGE_SCHEMA_VERSION, len(PROTOCOL_NAME)]) + PROTOCOL_NAME
        connecting.sendall(preamble)
        verdict = self._receive_exactly(connecting, 1)[0]
        if verdict == HANDSHAKE_ACCEPTED:
            return
        if verdict == HANDSHAKE_INCOMPATIBLE_SCHEMA:
            raise EventStreamError(
                "IncompatibleSchema",
                f"Broker {self._address} runs a release with another message schema than "
                f"version {MESSAGE_SCHEMA_VERSION}; use the client library of that release",
            )
        raise EventStreamError(
            "ProtocolNotAccepted",
            f"Broker {self._address} does not accept the 'json' wire protocol; "
            "add it to the broker's network.accepted_protocols",
        )

    @staticmethod
    def _receive_exactly(connected: socket.socket, byte_count: int) -> bytes:
        received = bytearray()
        while len(received) < byte_count:
            chunk = connected.recv(byte_count - len(received))
            if not chunk:
                raise ConnectionError("the broker closed the connection")
            received += chunk
        return bytes(received)

    def _drop_socket(self) -> None:
        if self._socket is not None:
            self._socket.close()
            self._socket = None
