from __future__ import annotations

import json
import logging
import time
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

logger = logging.getLogger(__name__)


class ApiHttpClient:
    """HTTP client for Finwire API with retry logic."""

    def __init__(
        self,
        base_url: str,
        timeout_seconds: int = 90,
        max_retries: int = 5,
        retry_base_delay_seconds: float = 1.5,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds
        self.max_retries = max_retries
        self.retry_base_delay_seconds = retry_base_delay_seconds

    @staticmethod
    def _retry_after_seconds(exc: HTTPError) -> int | None:
        retry_after = exc.headers.get("Retry-After")
        if not retry_after:
            return None
        try:
            value = int(retry_after)
            return value if value >= 0 else None
        except ValueError:
            return None

    @staticmethod
    def _is_retryable_http(status_code: int, detail: str) -> bool:
        if status_code in {429, 500, 502, 503, 504}:
            return True
        if status_code == 403:
            body = detail.lower()
            return "error code: 1010" in body or "access denied" in body or "cloudflare" in body
        return False

    def get_json(self, endpoint: str) -> dict[str, Any]:
        if not endpoint.startswith("/"):
            endpoint = "/" + endpoint
        url = self.base_url + endpoint
        request = Request(
            url,
            headers={
                "Accept": "application/json",
                "User-Agent": "finwire-api-etl/2.0 (+python urllib databricks)",
            },
            method="GET",
        )
        raw: str | None = None

        for attempt in range(self.max_retries + 1):
            try:
                with urlopen(request, timeout=self.timeout_seconds) as response:
                    raw = response.read().decode("utf-8")
                break
            except HTTPError as exc:
                detail = exc.read().decode("utf-8", errors="replace")
                should_retry = attempt < self.max_retries and self._is_retryable_http(exc.code, detail)
                if not should_retry:
                    raise RuntimeError(f"HTTP {exc.code} for GET {endpoint}: {detail}") from exc

                retry_after = self._retry_after_seconds(exc)
                delay = retry_after if retry_after is not None else self.retry_base_delay_seconds * (2**attempt)
                logger.warning(
                    f"Retryable HTTP {exc.code} for GET {endpoint}; "
                    f"attempt {attempt + 1}/{self.max_retries + 1}. Sleeping {delay:.1f}s."
                )
                time.sleep(delay)
            except URLError as exc:
                if attempt >= self.max_retries:
                    raise RuntimeError(f"Network error for GET {endpoint}: {exc}") from exc
                delay = self.retry_base_delay_seconds * (2**attempt)
                logger.warning(
                    f"Network error for GET {endpoint}; "
                    f"attempt {attempt + 1}/{self.max_retries + 1}. Sleeping {delay:.1f}s."
                )
                time.sleep(delay)

        if raw is None:
            raise RuntimeError(f"No response body for GET {endpoint} after retries")

        try:
            payload = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"Invalid JSON from GET {endpoint}: {raw[:500]}") from exc

        if not isinstance(payload, dict):
            raise RuntimeError(f"Unexpected response type from GET {endpoint}: {type(payload).__name__}")

        return payload
