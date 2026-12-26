"""The demo commands: whose organization it is, and what they refuse to do."""

from __future__ import annotations

import asyncio
import io
import json
from datetime import UTC, datetime, timedelta
from email.message import Message
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest

from app.core.config import get_settings
from simulator.demo.account import Account, Membership, choose, confirmed
from simulator.demo.cli import main
from simulator.demo.records import DemoError

URL = "http://web.test"
PASSWORD = "a-password-nobody-may-see"
MINE, OTHER = uuid4(), uuid4()


def membership(
    identifier: UUID = MINE,
    name: str = "Spree Couriers",
    role: str = "owner",
    status: str = "active",
) -> dict[str, Any]:
    return {
        "organization": {"id": str(identifier), "name": name},
        "membership_id": str(uuid4()),
        "role": role,
        "membership_status": status,
    }


class Api:
    """Stands in for ``urlopen`` and records every request."""

    def __init__(self, *memberships: dict[str, Any]) -> None:
        self.memberships = list(memberships) or [membership()]
        self.user_id = uuid4()
        self.sign_ins = 0
        self.calls: list[tuple[str, dict[str, str]]] = []

    def __call__(self, request: Any, timeout: float) -> Any:
        path = request.full_url.removeprefix(f"{URL}/api/v1")
        self.calls.append((path, {k.lower(): v for k, v in request.header_items()}))
        if path == "/auth/login":
            self.sign_ins += 1
            return self._answer({"access_token": f"token-{self.sign_ins}"})
        if path == "/auth/me":
            return self._answer({"id": str(self.user_id), "email": "me@example.com"})
        if path == "/organizations":
            return self._answer(self.memberships)
        return self._answer({})

    @staticmethod
    def _answer(body: Any) -> Any:
        response: Any = io.BytesIO(json.dumps(body).encode())
        response.status = 200
        response.headers = Message()
        return response


@pytest.fixture
def api(monkeypatch: pytest.MonkeyPatch) -> Api:
    stub = Api()
    monkeypatch.setattr("simulator.api.urlopen", stub)
    monkeypatch.setenv("FLEETPULSE_PASSWORD", PASSWORD)
    return stub


def account(**more: Any) -> Account:
    return Account(URL, "me@example.com", PASSWORD, **more)


# -- which organization ------------------------------------------------------------
def test_the_only_organization_is_the_one(api: Api) -> None:
    mine = account()
    chosen = asyncio.run(mine.open(None))
    assert (chosen.organization_id, chosen.name) == (MINE, "Spree Couriers")
    assert mine.user_id == api.user_id


def test_every_request_afterwards_names_the_organization(api: Api) -> None:
    async def run() -> None:
        mine = account()
        await mine.open(None)
        await mine.request("GET", "/api/v1/vehicles", headers={"X-Correlation-ID": "step"})

    asyncio.run(run())
    path, headers = api.calls[-1]
    assert path == "/vehicles"
    assert headers["x-organization-id"] == str(MINE)
    assert headers["x-correlation-id"] == "step"
    assert headers["authorization"] == "Bearer token-1"


MANY = [
    Membership(MINE, "Spree Couriers", "owner"),
    Membership(OTHER, "Elbe Freight", "admin"),
    Membership(uuid4(), "Isar Bikes", "dispatcher"),
]


def test_with_several_organizations_one_has_to_be_named() -> None:
    with pytest.raises(DemoError) as error:
        choose(MANY, None)
    assert "--organization" in str(error.value)
    assert str(MINE) in str(error.value) and "Elbe Freight" in str(error.value)
    assert choose(MANY, str(OTHER)).name == "Elbe Freight"
    assert choose(MANY, "spree couriers").organization_id == MINE


def test_a_name_that_two_organizations_have_is_not_enough() -> None:
    twins = [*MANY, Membership(uuid4(), "Spree Couriers", "owner")]
    with pytest.raises(DemoError, match="id"):
        choose(twins, "Spree Couriers")
    assert choose(twins, str(MINE)).organization_id == MINE


@pytest.mark.parametrize("wanted", [str(uuid4()), "Somebody Else"])
def test_an_organization_of_others_cannot_be_chosen(wanted: str) -> None:
    with pytest.raises(DemoError, match="not a member"):
        choose(MANY, wanted)


def test_only_owners_and_admins_may() -> None:
    with pytest.raises(DemoError, match="owner or an admin"):
        choose(MANY, "Isar Bikes")


def test_without_an_organization_nothing_is_created() -> None:
    with pytest.raises(DemoError, match="no organization"):
        choose([], None)


def test_an_organization_that_was_left_does_not_count(api: Api) -> None:
    api.memberships = [membership(OTHER, "Old", status="deactivated"), membership()]
    assert asyncio.run(account().open(None)).organization_id == MINE


# -- signing in ------------------------------------------------------------
def test_the_sign_in_is_renewed_before_it_ends(api: Api) -> None:
    now = datetime(2026, 12, 26, tzinfo=UTC)

    async def run() -> None:
        nonlocal now
        mine = account(clock=lambda: now)
        await mine.open(None)
        now += timedelta(minutes=9)
        await mine.request("GET", "/api/v1/vehicles")
        assert api.sign_ins == 1
        now += timedelta(minutes=2)
        # Several at once, one new sign-in: there is a limit of five a minute.
        await asyncio.gather(*(mine.request("GET", "/api/v1/vehicles") for _ in range(6)))
        assert api.sign_ins == 2

    asyncio.run(run())
    assert api.calls[-1][1]["authorization"] == "Bearer token-2"


# -- confirmation ------------------------------------------------------------
@pytest.mark.parametrize(
    ("given", "typed", "expected"),
    [
        (None, "Spree Couriers", True),
        (None, " Spree Couriers ", True),
        (None, "yes", False),
        (None, "", False),
        ("Spree Couriers", None, True),
        ("Elbe Freight", None, False),
    ],
)
def test_a_reset_needs_the_name(given: str | None, typed: str | None, expected: bool) -> None:
    def ask(prompt: str) -> str:
        assert typed is not None, "it must not ask when the name was given"
        return typed

    assert confirmed("Spree Couriers", given, ask) is expected


def test_without_a_keyboard_nothing_is_confirmed() -> None:
    def ask(prompt: str) -> str:
        raise EOFError

    assert confirmed("Spree Couriers", None, ask) is False


# -- the command ------------------------------------------------------------
@pytest.mark.parametrize("environment", ["staging", "production"])
@pytest.mark.parametrize("command", ["seed", "check", "reset"])
def test_it_refuses_deployed_environments(
    api: Api, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
    environment: str, command: str, tmp_path: Path,
) -> None:  # fmt: skip
    settings = get_settings().model_copy(update={"app_env": environment})
    monkeypatch.setattr("simulator.demo.cli.get_settings", lambda: settings)
    arguments = ["--api-url", URL, "--state", str(tmp_path), command, "--email", "me@example.com"]
    assert main(arguments) == 1
    assert environment in capsys.readouterr().err
    assert api.calls == []


def test_traffic_without_a_demo_says_what_to_do(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["--api-url", URL, "--state", str(tmp_path), "traffic"]) == 1
    assert "no demo data" in capsys.readouterr().err


def test_errors_never_show_the_password(
    api: Api, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    api.memberships = [membership(role="analyst")]
    settings = get_settings().model_copy(update={"app_env": "development"})
    monkeypatch.setattr("simulator.demo.cli.get_settings", lambda: settings)
    code = main(["--api-url", URL, "--state", str(tmp_path), "seed", "--email", "me@example.com"])
    shown = capsys.readouterr()
    assert code == 1
    assert "owner or an admin" in shown.err
    assert PASSWORD not in shown.out + shown.err and "token-1" not in shown.out + shown.err
