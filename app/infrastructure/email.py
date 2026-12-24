"""E-mail providers.

One small interface, three implementations selected by ``EMAIL_PROVIDER``:

* ``smtp``: any SMTP relay (:mod:`smtplib` from the standard library, run in a
  thread). This is how a hosted provider is connected too: they all accept SMTP;
* ``capture``: writes each message to a directory and sends nothing. For
  development and tests; refused in staging/production by the settings;
* ``disabled``: no provider, no e-mail is ever queued.

``send`` returning means that the provider *accepted* the message. SMTP does not
say whether it reached the recipient, so nothing here claims that.

Every failure becomes a :class:`TemporaryEmailError` (retry) or a
:class:`PermanentEmailError` (this message can never be accepted) with a short
code. Provider replies are never logged or stored: they often contain the
recipient's address.
"""

from __future__ import annotations

import asyncio
import contextlib
import re
import smtplib
import ssl
from collections.abc import Iterator
from dataclasses import dataclass, field
from email.message import EmailMessage
from email.policy import SMTP as SMTP_POLICY
from email.utils import formataddr, formatdate
from pathlib import Path
from typing import Protocol

from app.core.config import Settings


class EmailError(Exception):
    """The provider did not accept the message. ``code`` is safe to store and log."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


class TemporaryEmailError(EmailError):
    """Trying again later can succeed."""


class PermanentEmailError(EmailError):
    """This message will never be accepted."""


@dataclass(frozen=True, slots=True)
class OutgoingEmail:
    to: str
    subject: str
    text: str
    html: str
    #: Stable across retries, so that a receiving system can recognise a repeat.
    message_id: str = field(repr=False)


class EmailProvider(Protocol):
    @property
    def name(self) -> str: ...

    async def send(self, message: OutgoingEmail) -> None:
        """Hand the message over, or raise an :class:`EmailError`."""
        ...


@dataclass(frozen=True, slots=True)
class Sender:
    address: str
    name: str

    @property
    def domain(self) -> str:
        return self.address.rpartition("@")[2]

    def build(self, message: OutgoingEmail) -> EmailMessage:
        built = EmailMessage(policy=SMTP_POLICY)
        built["From"] = formataddr((self.name, self.address))
        built["To"] = message.to
        # A header is one line whatever a shipment reference contains.
        built["Subject"] = re.sub(r"\s+", " ", message.subject).strip()
        built["Date"] = formatdate(usegmt=True)
        built["Message-ID"] = f"<{message.message_id}@{self.domain}>"
        # Keeps out-of-office replies and mailing loops away.
        built["Auto-Submitted"] = "auto-generated"
        built.set_content(message.text)
        built.add_alternative(message.html, subtype="html")
        return built


class CaptureEmailProvider:
    """Stores messages as ``<message id>.eml`` instead of sending them."""

    name = "capture"

    def __init__(self, sender: Sender, directory: str) -> None:
        self._sender = sender
        self._directory = Path(directory)

    async def send(self, message: OutgoingEmail) -> None:
        content = self._sender.build(message).as_bytes()

        def write() -> None:
            self._directory.mkdir(parents=True, exist_ok=True)
            (self._directory / f"{message.message_id}.eml").write_bytes(content)

        try:
            await asyncio.to_thread(write)
        except OSError as exc:
            raise TemporaryEmailError("capture_failed") from exc


class SmtpEmailProvider:
    """Hands each message to an SMTP relay on a connection of its own."""

    name = "smtp"

    def __init__(
        self,
        sender: Sender,
        *,
        host: str,
        port: int,
        security: str,
        username: str | None,
        password: str | None,
        timeout_seconds: float,
        tls_context: ssl.SSLContext | None = None,
    ) -> None:
        self._sender = sender
        self._host = host
        self._port = port
        self._security = security
        self._username = username
        self._password = password
        self._timeout = timeout_seconds
        # Verifies the certificate and the host name.
        self._tls = tls_context or ssl.create_default_context()

    async def send(self, message: OutgoingEmail) -> None:
        built = self._sender.build(message)
        await asyncio.to_thread(self._send, built, message.to)

    def _send(self, message: EmailMessage, recipient: str) -> None:
        try:
            with self._connected() as connection:
                if self._security == "starttls":
                    connection.starttls(context=self._tls)
                if self._username is not None and self._password is not None:
                    connection.login(self._username, self._password)
                connection.send_message(message, self._sender.address, [recipient])
        except smtplib.SMTPRecipientsRefused as exc:
            code = max((reply[0] for reply in exc.recipients.values()), default=450)
            if code >= 500:
                raise PermanentEmailError("recipient_refused") from None
            raise TemporaryEmailError("recipient_deferred") from None
        except smtplib.SMTPAuthenticationError:
            # Our configuration is wrong, not this message.
            raise TemporaryEmailError("provider_auth_failed") from None
        except smtplib.SMTPSenderRefused:
            raise TemporaryEmailError("sender_refused") from None
        except smtplib.SMTPNotSupportedError:
            raise TemporaryEmailError("provider_capability_missing") from None
        except smtplib.SMTPDataError as exc:
            if exc.smtp_code >= 500:
                raise PermanentEmailError("message_refused") from None
            raise TemporaryEmailError("message_deferred") from None
        except smtplib.SMTPException:
            raise TemporaryEmailError("provider_error") from None
        except ssl.SSLError:
            raise TemporaryEmailError("tls_failed") from None
        except OSError:  # includes timeouts
            raise TemporaryEmailError("provider_unreachable") from None

    @contextlib.contextmanager
    def _connected(self) -> Iterator[smtplib.SMTP]:
        """A connection whose end cannot change the result.

        ``smtplib``'s own context manager raises when ``QUIT`` is answered with
        an error: an accepted message would be sent again.
        """
        connection = self._connect()
        try:
            yield connection
        finally:
            with contextlib.suppress(smtplib.SMTPException, OSError):
                connection.quit()
            connection.close()

    def _connect(self) -> smtplib.SMTP:
        if self._security == "tls":
            return smtplib.SMTP_SSL(
                self._host, self._port, timeout=self._timeout, context=self._tls
            )
        return smtplib.SMTP(self._host, self._port, timeout=self._timeout)


def email_provider(settings: Settings) -> EmailProvider | None:
    """The configured provider, or ``None`` when e-mail is disabled."""
    if settings.email_provider == "disabled":
        return None
    assert settings.email_from_address is not None  # validated by the settings
    sender = Sender(settings.email_from_address, settings.email_from_name)
    if settings.email_provider == "capture":
        assert settings.email_capture_dir is not None
        return CaptureEmailProvider(sender, settings.email_capture_dir)
    assert settings.smtp_host is not None
    return SmtpEmailProvider(
        sender,
        host=settings.smtp_host,
        port=settings.smtp_port,
        security=settings.smtp_security,
        username=settings.smtp_username,
        password=(
            settings.smtp_password.get_secret_value()
            if settings.smtp_password is not None
            else None
        ),
        timeout_seconds=settings.smtp_timeout_seconds,
    )
