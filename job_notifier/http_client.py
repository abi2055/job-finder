from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass, field
from http.client import HTTPException
from typing import Any
from urllib.error import HTTPError
from urllib.parse import urlencode, urlparse
from urllib.request import Request, urlopen


GITHUB_HOSTS = {"api.github.com", "raw.githubusercontent.com"}
MAX_RETRY_WAIT_SECONDS = 60.0


class FetchError(RuntimeError):
    """Raised when an HTTP request cannot be completed."""


@dataclass(frozen=True)
class HttpResponse:
    url: str
    status: int
    headers: dict[str, str]
    body: str

    def json(self) -> Any:
        return json.loads(self.body)


@dataclass
class HttpClient:
    timeout_seconds: float = 30.0
    max_retries: int = 2
    backoff_seconds: float = 1.0
    default_headers: dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.default_headers.setdefault("User-Agent", "job-notifier/0.1")
        self.default_headers.setdefault("Accept", "application/json, text/plain, */*")

    def get(
        self,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        query: dict[str, str | int | bool] | None = None,
    ) -> HttpResponse:
        if query:
            separator = "&" if "?" in url else "?"
            url = f"{url}{separator}{urlencode(query)}"

        request_headers = {**self.default_headers, **_github_auth(url), **(headers or {})}
        last_error: Exception | None = None

        for attempt in range(self.max_retries + 1):
            try:
                request = Request(url, headers=request_headers, method="GET")
                with urlopen(request, timeout=self.timeout_seconds) as response:
                    body = response.read().decode(response.headers.get_content_charset() or "utf-8")
                    return HttpResponse(
                        url=response.url,
                        status=response.status,
                        headers=dict(response.headers.items()),
                        body=body,
                    )
            except HTTPError as error:
                body = error.read().decode("utf-8", errors="replace")
                retryable = error.code == 429 or error.code >= 500
                if not retryable or attempt >= self.max_retries:
                    raise FetchError(f"GET {url} failed with HTTP {error.code}: {body[:500]}") from error
                last_error = error
                if error.code == 429:
                    time.sleep(_retry_after_seconds(error.headers.get("Retry-After")))
                    continue
            except (OSError, HTTPException) as error:  # URLError, timeouts, dropped connections
                if attempt >= self.max_retries:
                    raise FetchError(f"GET {url} failed: {getattr(error, 'reason', error)}") from error
                last_error = error

            time.sleep(self.backoff_seconds * (attempt + 1))

        raise FetchError(f"GET {url} failed: {last_error}")


def _github_auth(url: str) -> dict[str, str]:
    """Send GITHUB_TOKEN to GitHub only: other APIs reject it, and must never see it."""
    token = os.getenv("GITHUB_TOKEN")
    parsed = urlparse(url)
    if token and parsed.scheme == "https" and parsed.hostname in GITHUB_HOSTS:
        return {"Authorization": f"Bearer {token}"}
    return {}


def _retry_after_seconds(value: str | None) -> float:
    try:
        seconds = float(value) if value else 20.0
    except ValueError:
        seconds = 20.0
    return min(max(seconds, 1.0), MAX_RETRY_WAIT_SECONDS)
