"""
tfl_client.py — Authenticated HTTP client for the TfL Unified API.

- app_key is merged into every request's query params automatically.
- Transient failures (network errors, 429, 5xx) are retried with exponential
  backoff; other 4xx responses fail immediately.
- The app_key is part of the URL, so nothing that contains the URL may reach the
  logs: httpx's own request logging is silenced and its HTTPStatusError (whose
  message embeds the URL) is replaced by TflApiError.
"""

import logging
from typing import Any

import httpx
from tenacity import Retrying, retry_if_exception, stop_after_attempt, wait_exponential

from config import TflConfig

logger = logging.getLogger(__name__)

# httpx logs the full request URL, including app_key, at INFO.
logging.getLogger("httpx").setLevel(logging.WARNING)

_BASE_URL = "https://api.tfl.gov.uk"

# Separate connect vs read timeout: connect should be short; TfL arrivals can
# be a slow read on busy stops.
_TIMEOUT = httpx.Timeout(connect=10.0, read=30.0, write=10.0, pool=5.0)

_MAX_ATTEMPTS = 4


class TflApiError(RuntimeError):
    """The TfL API answered with an error status. Never contains the app_key."""

    def __init__(self, path: str, status_code: int) -> None:
        super().__init__(f"TfL API returned HTTP {status_code} for {path}")
        self.status_code = status_code


def _is_transient(exc: BaseException) -> bool:
    if isinstance(exc, TflApiError):
        return exc.status_code == 429 or exc.status_code >= 500
    return isinstance(exc, httpx.TransportError)


class TflClient:
    """Thin wrapper around httpx.Client that injects auth, retries and hides the key."""

    def __init__(
        self,
        config: TflConfig,
        transport: httpx.BaseTransport | None = None,
        backoff_secs: float = 1.0,
    ) -> None:
        self._app_key = config.app_key
        self._backoff_secs = backoff_secs
        self._client = httpx.Client(base_url=_BASE_URL, transport=transport, timeout=_TIMEOUT)

    def get(self, path: str, params: dict[str, Any] | None = None) -> Any:
        """GET *path* and return the parsed JSON body."""
        logger.debug("GET %s  params=%s", path, params or {})
        retrying = Retrying(
            retry=retry_if_exception(_is_transient),
            stop=stop_after_attempt(_MAX_ATTEMPTS),
            wait=wait_exponential(multiplier=self._backoff_secs, max=10),
            reraise=True,
        )
        return retrying(self._get_once, path, params)

    def _get_once(self, path: str, params: dict[str, Any] | None) -> Any:
        response = self._client.get(path, params={**(params or {}), "app_key": self._app_key})
        if response.is_error:
            raise TflApiError(path, response.status_code)
        return response.json()

    def close(self) -> None:
        self._client.close()

    # Support usage as a context manager: `with TflClient(cfg) as client:`
    def __enter__(self) -> "TflClient":
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()
