"""E-mail providers against a real (local, scripted) SMTP server."""

from __future__ import annotations

from email import message_from_bytes, policy
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from app.core.config import Settings
from app.infrastructure.email import (
    CaptureEmailProvider,
    EmailError,
    OutgoingEmail,
    PermanentEmailError,
    Sender,
    SmtpEmailProvider,
    TemporaryEmailError,
    email_provider,
)
from tests.smtp_server import SmtpServer

SENDER = Sender("noreply@fleetpulse.example", "FleetPulse")
EMAIL = OutgoingEmail(
    to="dispatcher@example.test",
    subject="Shipment SHP-1 is delayed",
    text="It is 42 minutes late.",
    html="<p>It is <b>42</b> minutes late.</p>",
    message_id="delivery-1",
)


def smtp(server: SmtpServer, **overrides: Any) -> SmtpEmailProvider:
    options: dict[str, Any] = {
        "host": "127.0.0.1",
        "port": server.port,
        "security": "none",
        "username": None,
        "password": None,
        "timeout_seconds": 2,
        **overrides,
    }
    return SmtpEmailProvider(SENDER, **options)


@pytest.mark.asyncio
async def test_a_message_is_handed_to_the_relay_with_both_bodies_and_a_stable_id() -> None:
    async with SmtpServer() as server:
        await smtp(server).send(EMAIL)
        await smtp(server).send(EMAIL)
    first, second = server.received
    assert server.recipients == [EMAIL.to] * 2
    assert first["Subject"] == EMAIL.subject
    assert first["From"] == "FleetPulse <noreply@fleetpulse.example>"
    # A retry is recognisable as the same message.
    assert first["Message-ID"] == second["Message-ID"] == "<delivery-1@fleetpulse.example>"
    text, html = first.get_body(("plain",)), first.get_body(("html",))
    assert text is not None and text.get_content().strip() == EMAIL.text
    assert html is not None and "<b>42</b>" in html.get_content()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("replies", "error", "code"),
    [
        ({"RCPT": ["550 no such user"]}, PermanentEmailError, "recipient_refused"),
        ({"RCPT": ["452 mailbox full"]}, TemporaryEmailError, "recipient_deferred"),
        ({".": ["554 looks like spam"]}, PermanentEmailError, "message_refused"),
        ({".": ["451 try later"]}, TemporaryEmailError, "message_deferred"),
        ({"MAIL": ["550 not your domain"]}, TemporaryEmailError, "sender_refused"),
        ({".": ["drop"]}, TemporaryEmailError, "provider_error"),
        ({"RCPT": ["hang"]}, TemporaryEmailError, "provider_error"),
    ],
)
async def test_provider_failures_are_classified(
    replies: dict[str, list[str]], error: type[EmailError], code: str
) -> None:
    async with SmtpServer(replies=replies) as server:
        with pytest.raises(error) as raised:
            await smtp(server, timeout_seconds=0.5).send(EMAIL)
    assert raised.value.code == code
    # What the provider said (it may quote the address) is not carried along.
    assert "example.test" not in repr(raised.value)
    assert server.received == []


@pytest.mark.asyncio
@pytest.mark.parametrize("farewell", ["421 too many connections", "drop", "hang"])
async def test_an_accepted_message_stays_accepted_however_the_connection_ends(
    farewell: str,
) -> None:
    """Otherwise it would be sent again."""
    async with SmtpServer(replies={"QUIT": [farewell]}) as server:
        await smtp(server, timeout_seconds=0.5).send(EMAIL)
    assert len(server.received) == 1


@pytest.mark.asyncio
async def test_a_refusal_is_not_hidden_by_how_the_connection_ends() -> None:
    replies = {"RCPT": ["550 no such user"], "QUIT": ["421 too many connections"]}
    async with SmtpServer(replies=replies) as server:
        with pytest.raises(PermanentEmailError, match="recipient_refused"):
            await smtp(server).send(EMAIL)


@pytest.mark.asyncio
async def test_an_unreachable_relay_is_a_temporary_failure() -> None:
    async with SmtpServer() as server:
        pass
    with pytest.raises(TemporaryEmailError, match="provider_unreachable"):
        await smtp(server).send(EMAIL)


@pytest.mark.asyncio
async def test_credentials_are_never_sent_when_the_relay_offers_no_encryption() -> None:
    async with SmtpServer() as server:
        with pytest.raises(TemporaryEmailError, match="provider_capability_missing"):
            await smtp(server, security="starttls", username="u", password="p").send(EMAIL)
    assert server.received == []


@pytest.mark.asyncio
async def test_a_subject_cannot_add_headers() -> None:
    hostile = OutgoingEmail(
        to=EMAIL.to,
        subject="Shipment X\r\nBcc: attacker@example.test",
        text="t",
        html="h",
        message_id="m",
    )
    async with SmtpServer() as server:
        await smtp(server).send(hostile)
    assert server.received[0]["Bcc"] is None
    assert server.recipients == [EMAIL.to]


@pytest.mark.asyncio
async def test_the_development_provider_stores_messages_and_sends_nothing(tmp_path: Path) -> None:
    provider = CaptureEmailProvider(SENDER, str(tmp_path / "mail"))
    await provider.send(EMAIL)
    await provider.send(EMAIL)  # a retry replaces the same file
    (stored,) = (tmp_path / "mail").iterdir()
    parsed = message_from_bytes(stored.read_bytes(), policy=policy.default)
    assert parsed["To"] == EMAIL.to


# ----------------------------------------------------------------- settings
def settings(**values: Any) -> Settings:
    return Settings(_env_file=None, **values)


SMTP = {
    "email_provider": "smtp",
    "email_from_address": "noreply@fleetpulse.example",
    "smtp_host": "relay",
}
DEPLOYED = {
    "app_env": "production",
    "allowed_hosts": "api.example.com",
    "auth_jwt_secret": "x7" * 20,
    "kafka_allow_plaintext": True,
}


def test_email_is_disabled_unless_configured() -> None:
    assert email_provider(settings()) is None
    provider = email_provider(settings(**SMTP))
    assert provider is not None and provider.name == "smtp"


@pytest.mark.parametrize(
    ("values", "message"),
    [
        ({"email_provider": "smtp", "smtp_host": "relay"}, "EMAIL_FROM_ADDRESS"),
        ({**SMTP, "smtp_host": ""}, "SMTP_HOST"),
        ({**SMTP, "email_from_address": "not an address"}, "EMAIL_FROM_ADDRESS"),
        ({**SMTP, "smtp_username": "u"}, "configured together"),
        (
            {**SMTP, "smtp_username": "u", "smtp_password": "p", "smtp_security": "none"},
            "unencrypted",
        ),
        ({**SMTP, **DEPLOYED, "smtp_security": "none"}, "unencrypted"),
        (
            {
                **DEPLOYED,
                "email_provider": "capture",
                "email_from_address": "a@b.example",
                "email_capture_dir": "/tmp/mail",
            },
            "refused in staging/production",
        ),
        ({"email_provider": "capture", "email_from_address": "a@b.example"}, "EMAIL_CAPTURE_DIR"),
        ({"email_lease_seconds": 20, "smtp_timeout_seconds": 10}, "EMAIL_LEASE_SECONDS"),
        ({**DEPLOYED, "app_public_url": "http://fleet.example.com"}, "https"),
    ],
)
def test_unusable_email_settings_stop_the_process(values: dict[str, Any], message: str) -> None:
    with pytest.raises(ValidationError, match=message):
        settings(**values)


def test_the_smtp_password_is_never_shown() -> None:
    configured = settings(**SMTP, smtp_username="u", smtp_password="s3cret-relay-password")
    assert "s3cret-relay-password" not in repr(configured)
    with pytest.raises(ValidationError) as raised:
        settings(**{**SMTP, "smtp_host": ""}, smtp_username="u", smtp_password="s3cret-relay")
    assert "s3cret-relay" not in str(raised.value)
