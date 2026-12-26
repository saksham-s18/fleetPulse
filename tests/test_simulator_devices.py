"""Signed in as a person, the simulator reports as devices do: one credential per vehicle."""

import io
import json
from email.message import Message
from typing import Any
from urllib.error import HTTPError
from uuid import uuid4

import pytest

from simulator.cli import main


class Api:
    """Stands in for ``urlopen`` and records every request."""

    def __init__(self, vehicles: list[str], *, refuse: str = "") -> None:
        self.vehicles = vehicles
        self.refuse = refuse
        self.calls: list[tuple[str, str, Any, dict[str, str]]] = []

    def __call__(self, request: Any, timeout: float) -> Any:
        path = request.full_url.removeprefix("http://web.test/api/v1").partition("?")[0]
        body = json.loads(request.data) if request.data else None
        headers = {name.lower(): value for name, value in request.header_items()}
        self.calls.append((request.get_method(), path, body, headers))
        if self.refuse and path.endswith(self.refuse):
            answer = io.BytesIO(b'{"error": {"message": "Not for you."}}')
            raise HTTPError(request.full_url, 403, "Forbidden", Message(), answer)
        if path == "/auth/login":
            return self._answer({"access_token": "the-token", "expires_in": 900})
        if path == "/vehicles":
            items = [{"id": item, "status": "active"} for item in self.vehicles]
            return self._answer({"items": items, "pages": 1})
        if path.endswith("/device-credentials"):
            vehicle = path.split("/")[2]
            return self._answer({"id": f"credential-{vehicle}", "token": f"device-{vehicle}"}, 201)
        return self._answer({}, 202)

    @staticmethod
    def _answer(body: dict[str, Any], status: int = 200) -> Any:
        response: Any = io.BytesIO(json.dumps(body).encode())
        response.status = status
        response.headers = Message()
        return response

    def to(self, ending: str) -> list[tuple[str, str, Any, dict[str, str]]]:
        return [call for call in self.calls if call[1].endswith(ending)]


def run(monkeypatch: pytest.MonkeyPatch, api: Api, *extra: str) -> int:
    for module in ("api", "vehicles", "transport"):
        monkeypatch.setattr(f"simulator.{module}.urlopen", api)
    monkeypatch.setenv("FLEETPULSE_PASSWORD", "a-password")
    options = ["--api-url=http://web.test", "--duration=0.2", "--interval=0.1", "--vehicles=2"]
    return main(["--email=kim@example.test", *options, *extra])


def test_every_vehicle_reports_with_a_credential_that_ends_with_the_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    vehicles = [str(uuid4()), str(uuid4())]
    api = Api(vehicles)
    assert run(monkeypatch, api) == 0

    assert api.to("/auth/login")[0][2] == {"email": "kim@example.test", "password": "a-password"}
    issued = api.to("/device-credentials")
    assert [call[1].split("/")[2] for call in issued] == vehicles
    assert {call[3]["authorization"] for call in issued} == {"Bearer the-token"}

    # Without --ingestion-url the positions go to the same API.
    positions = api.to("/locations")
    assert positions
    for _, _, event, headers in positions:
        assert headers["x-device-token"] == f"device-{event['vehicle_id']}"
        assert "authorization" not in headers

    revoked = [call[1] for call in api.to("/revoke")]
    assert revoked == [f"/device-credentials/credential-{item}/revoke" for item in vehicles]
    assert api.calls[-1][1].endswith("/revoke")


@pytest.mark.parametrize("step", ["/auth/login", "/device-credentials"])
def test_a_refusal_is_explained_and_nothing_is_sent(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], step: str
) -> None:
    api = Api([str(uuid4())], refuse=step)
    assert run(monkeypatch, api) == 1
    output = "".join(capsys.readouterr())
    assert "HTTP 403: Not for you." in output
    assert "a-password" not in output
    assert not api.to("/locations")


def test_only_one_way_to_authenticate(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert run(monkeypatch, Api([]), "--token=x") == 1
    assert "mutually exclusive" in "".join(capsys.readouterr())
