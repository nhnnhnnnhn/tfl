"""
tfl_client.py — Authenticated HTTP client for the TfL Unified API.

Key design decisions:
- app_key is merged into every request's query params automatically so
  callers never need to remember to pass it.
- httpx.HTTPTransport(retries=N) handles network-level retries (connection
  errors, reset connections) without any manual retry loops.
- A Timeout object separates connect from read timeouts; TfL sometimes has
  slow read latency on the arrivals endpoint.
- raise_for_status() converts 4xx/5xx into an exception at the point of call
  rather than silently returning bad data.
"""

import logging
from typing import Any

import httpx

from config import TflConfig

logger = logging.getLogger(__name__)

_BASE_URL = "https://api.tfl.gov.uk"

# Separate connect vs read timeout: connect should be short; TfL arrivals can
# be a slow read on busy stops.
_TIMEOUT = httpx.Timeout(connect=10.0, read=30.0, write=10.0, pool=5.0)


class TflClient:
    """Thin wrapper around httpx.Client that injects auth and handles errors."""

    def __init__(self, config: TflConfig) -> None:
        self._app_key = config.app_key
        # HTTPTransport(retries=3) retries on transient connection failures.
        # It does NOT retry on HTTP-level errors (4xx/5xx) — that is intentional
        # so we don't silently retry a 401 or 429 in a loop.
        transport = httpx.HTTPTransport(retries=3)
        self._client = httpx.Client(
            base_url=_BASE_URL,
            transport=transport,
            timeout=_TIMEOUT,
        )

    def get(self, path: str, params: dict[str, Any] | None = None) -> Any:
        """
        GET *path* and return the parsed JSON body.

        app_key is always appended; callers only pass domain-specific params.
        """
        merged_params = {"app_key": self._app_key, **(params or {})}
        visible = {k: v for k, v in merged_params.items() if k != "app_key"}
        logger.debug("GET %s  params=%s", path, visible)

        response = self._client.get(path, params=merged_params)

        # Raise immediately on HTTP errors so the caller gets a clear exception
        # rather than attempting to parse an error body as valid data.
        response.raise_for_status()

        return response.json()

    def close(self) -> None:
        self._client.close()

    # Support usage as a context manager: `with TflClient(cfg) as client:`
    def __enter__(self) -> "TflClient":
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()
