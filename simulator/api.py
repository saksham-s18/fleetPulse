"""A minimal JSON client for the FleetPulse REST API (standard library only)."""

from __future__ import annotations

import asyncio
import json
from typing import Any
from urllib.error import HTTPError
from urllib.parse import urlencode, urlparse
from urllib.request import Request, urlopen


class ApiError(RuntimeError):
    def __init__(self, method: str, path: str, status: int, message: str) -> None:
        super().__init__(f"{method} {path} -> HTTP {status}: {message}")
        self.status = status


class ApiClient:
    def __init__(
        self,
        base_url: str,
        *,
        access_token: str | None = None,
        service_token: str | None = None,
        timeout_seconds: float = 15.0,
    ) -> None:
        parsed = urlparse(base_url)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ValueError("api url must be an absolute http(s) URL")
        if access_token is not None and service_token is not None:
            raise ValueError("configure either an access token or a service token, not both")
        self._base = base_url.rstrip("/")
        self._access_token = access_token
        self._service_token = service_token
        self._timeout = timeout_seconds

    async def request(
        self,
        method: str,
        path: str,
        *,
        body: dict[str, Any] | None = None,
        query: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> Any:
        return await asyncio.to_thread(self._request, method, path, body, query, headers or {})

    def _request(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None,
        query: dict[str, Any] | None,
        extra_headers: dict[str, str],
    ) -> Any:
        url = f"{self._base}{path}"
        if query:
            url = f"{url}?{urlencode({k: v for k, v in query.items() if v is not None})}"
        headers = {"Accept": "application/json", **extra_headers}
        data = None
        if body is not None:
            data = json.dumps(body, separators=(",", ":")).encode("utf-8")
            headers["Content-Type"] = "application/json"
        if self._access_token is not None:
            headers["Authorization"] = f"Bearer {self._access_token}"
        if self._service_token is not None:
            headers["X-Service-Token"] = self._service_token
        request = Request(url, data=data, headers=headers, method=method)
        try:
            with urlopen(request, timeout=self._timeout) as response:
                raw = response.read()
        except HTTPError as exc:
            raise ApiError(method, path, exc.code, _error_message(exc)) from exc
        except OSError as exc:
            raise ApiError(method, path, 0, f"unreachable: {exc}") from exc
        if not raw:
            return None
        return json.loads(raw.decode("utf-8"))


def _error_message(exc: HTTPError) -> str:
    try:
        document = json.loads(exc.read() or b"{}")
    except (OSError, ValueError):
        return exc.reason if isinstance(exc.reason, str) else "error"
    error = document.get("error") if isinstance(document, dict) else None
    if isinstance(error, dict) and isinstance(error.get("message"), str):
        return str(error["message"])
    return "error"
