"""Records as applications write and read them."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional, Union

# Keys and values are bytes on the cluster; text is accepted and stored as UTF-8.
BytesOrText = Union[bytes, bytearray, str]


def as_bytes(content: BytesOrText) -> bytes:
    return content.encode("utf-8") if isinstance(content, str) else bytes(content)


@dataclass(frozen=True)
class NewRecord:
    """A record to produce. Without a partition, records with the same key share a partition."""

    value: BytesOrText
    key: Optional[BytesOrText] = None
    partition: Optional[int] = None


@dataclass(frozen=True)
class RecordMetadata:
    """Where the cluster stored a produced record."""

    topic: str
    partition: int
    offset: int


@dataclass(frozen=True)
class Record:
    """A stored record."""

    topic: str
    partition: int
    offset: int
    timestamp_ms: int
    key: Optional[bytes]
    value: bytes

    @property
    def text(self) -> str:
        return self.value.decode("utf-8")

    @property
    def key_text(self) -> Optional[str]:
        return None if self.key is None else self.key.decode("utf-8")
