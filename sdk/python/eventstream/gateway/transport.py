"""JSON over HTTP to the gateway, using only the standard library."""

from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Mapping, Optional

from ..errors import EventStreamError
from ..retry import RetryPolicy

API_PREFIX = "/api/v1"
SERVICE_UNAVAILABLE = 503


def path_segment(name: object) -> str:
    return urllib.parse.quote(str(name), safe="")


class HttpTransport:
    def __init__(
        self,
        gateway_url: str,
        access_token: str,
        timeout_seconds: float,
        retry_policy: RetryPolicy,
    ) -> None:
        self._gateway_url = gateway_url.rstrip("/")
        self._access_token = access_token
        self._timeout_seconds = timeout_seconds
        self._retry_policy = retry_policy

    def call(
        self,
        method: str,
        api_path: str,
        body: Optional[Mapping[str, Any]] = None,
        query: Optional[Mapping[str, Any]] = None,
    ) -> Any:
        """Calls the versioned API and returns the decoded JSON answer, or None when there is none."""
        answer = self.call_for_text(method, API_PREFIX + api_path, body, query)
        return json.loads(answer) if answer else None

    def call_for_text(
        self,
        method: str,
        path: str,
        body: Optional[Mapping[str, Any]] = None,
        query: Optional[Mapping[str, Any]] = None,
    ) -> str:
        given_query = {name: value for name, value in (query or {}).items() if value is not None}
        url = self._gateway_url + path
        if given_query:
            url += "?" + urllib.parse.urlencode(given_query)
        return self._retry_policy.run(lambda: self._call_once(method, url, body))

    def _call_once(self, method: str, url: str, body: Optional[Mapping[str, Any]]) -> str:
        headers = {"Authorization": f"Bearer {self._access_token}", "Accept": "application/json"}
        content = None
        if body is not None:
            content = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        request = urllib.request.Request(url, data=content, headers=headers, method=method)

        try:
            with urllib.request.urlopen(request, timeout=self._timeout_seconds) as answer:
                return answer.read().decode("utf-8")
        except urllib.error.HTTPError as refusal:
            raise self._error_of(refusal.code, refusal.read().decode("utf-8", "replace")) from None
        except (urllib.error.URLError, OSError) as failure:
            raise EventStreamError.unreachable(f"Cannot reach the gateway at {url}: {failure}") from None

    @staticmethod
    def _error_of(http_status: int, answer: str) -> EventStreamError:
        try:
            described = json.loads(answer)["error"]
            code, message = described["code"], described["message"]
        except (ValueError, KeyError, TypeError):
            code, message = "HttpError", f"The gateway answered {http_status}: {answer}"
        return EventStreamError(
            code,
            message,
            is_retriable=http_status == SERVICE_UNAVAILABLE,
            http_status=http_status,
        )
