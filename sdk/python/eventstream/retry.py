"""Retrying requests that fail while the cluster moves leadership."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Callable, Optional, TypeVar

from .errors import EventStreamError

Outcome = TypeVar("Outcome")

# A new topic reaches every broker within moments, so a topic that is still unknown after a
# few attempts does not exist and waiting longer would not help.
UNKNOWN_TOPIC_ATTEMPTS = 4


@dataclass(frozen=True)
class RetryPolicy:
    """Retries with a doubling pause. The defaults keep trying for about eleven seconds,
    long enough to ride out a broker failure with the broker's default timeouts."""

    max_attempts: int = 10
    initial_backoff_seconds: float = 0.1
    max_backoff_seconds: float = 2.0

    def backoff_after(self, failed_attempts: int) -> float:
        doubled = self.initial_backoff_seconds * (2 ** (failed_attempts - 1))
        return min(doubled, self.max_backoff_seconds)

    def run(
        self,
        attempt: Callable[[], Outcome],
        before_retry: Optional[Callable[[], None]] = None,
    ) -> Outcome:
        failed_attempts = 0
        while True:
            try:
                return attempt()
            except EventStreamError as error:
                failed_attempts += 1
                if not self._is_worth_retrying(error, failed_attempts):
                    raise
            time.sleep(self.backoff_after(failed_attempts))
            if before_retry is not None:
                before_retry()

    def _is_worth_retrying(self, error: EventStreamError, failed_attempts: int) -> bool:
        attempt_limit = self.max_attempts
        if error.code == "UnknownTopicOrPartition":
            attempt_limit = min(attempt_limit, UNKNOWN_TOPIC_ATTEMPTS)
        return error.is_retriable and failed_attempts < attempt_limit
