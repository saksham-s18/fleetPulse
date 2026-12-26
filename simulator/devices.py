"""Report as devices do: every vehicle with a credential of its own.

People may not send positions, only devices may, each for its own vehicle. Whoever may
manage devices can therefore let the simulator issue credentials for one run.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from uuid import UUID

from simulator.api import ApiClient, ApiError

logger = logging.getLogger(__name__)

#: A run that is killed leaves its credentials behind; they end by themselves.
_LIFETIME_DAYS = 7


class SimulatedDevices:
    def __init__(
        self, api_url: str, email: str, password: str, *, timeout_seconds: float = 10.0
    ) -> None:
        self._url = api_url
        self._login = {"email": email, "password": password}
        self._timeout = timeout_seconds
        self._credentials: list[str] = []

    async def sign_in(self) -> str:
        """An access token; it is short-lived, so ask for a new one after a long time."""
        api = ApiClient(self._url, timeout_seconds=self._timeout)
        answer = await api.request("POST", "/api/v1/auth/login", body=self._login)
        return str(answer["access_token"])

    async def enrol(self, vehicle_ids: Iterable[UUID]) -> dict[UUID, str]:
        """Issue a credential for every vehicle and return the device tokens."""
        api = await self._client()
        tokens: dict[UUID, str] = {}
        for vehicle_id in vehicle_ids:
            issued = await api.request(
                "POST",
                f"/api/v1/vehicles/{vehicle_id}/device-credentials",
                body={"label": "Simulator", "expires_in_days": _LIFETIME_DAYS},
            )
            self._credentials.append(str(issued["id"]))
            tokens[vehicle_id] = str(issued["token"])
        return tokens

    async def retire(self) -> None:
        """Revoke what :meth:`enrol` issued."""
        if not self._credentials:
            return
        try:
            api = await self._client()
            while self._credentials:
                await api.request(
                    "POST",
                    f"/api/v1/device-credentials/{self._credentials[0]}/revoke",
                    body={"reason": "The simulation has ended"},
                )
                self._credentials.pop(0)
        except ApiError as exc:
            logger.warning(
                "%d credential(s) were not revoked and expire within %d days: %s",
                len(self._credentials),
                _LIFETIME_DAYS,
                exc,
            )

    async def _client(self) -> ApiClient:
        return ApiClient(
            self._url, access_token=await self.sign_in(), timeout_seconds=self._timeout
        )
