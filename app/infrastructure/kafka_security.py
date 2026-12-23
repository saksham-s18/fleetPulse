"""Kafka transport security shared by every Kafka client in FleetPulse.

One :class:`KafkaSecurity` value is built from settings and handed to every
producer, consumer and admin client (topic management included), so a process
can never talk to the broker with two different security postures.

Supported combinations:

==================  =============================  ====================================
``protocol``        authentication                 encryption
==================  =============================  ====================================
``PLAINTEXT``       none                           none (local development default)
``SSL``             optional client certificate    TLS
``SASL_SSL``        SASL PLAIN / SCRAM-SHA-256/512 TLS (recommended for production)
``SASL_PLAINTEXT``  SASL SCRAM only                none (PLAIN would send the password
                                                   in clear text and is refused)
==================  =============================  ====================================

Credentials are :class:`~pydantic.SecretStr` values; they never appear in
``repr``, ``str``, :meth:`KafkaSecurity.describe` or log lines. TLS material is
read from files (Kubernetes Secret volumes) when a client is created, so
rotated certificates are picked up by a rolling restart.
"""

from __future__ import annotations

import ssl
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, get_args

from pydantic import SecretStr

if TYPE_CHECKING:  # pragma: no cover - import for typing only
    from app.core.config import Settings

KafkaSecurityProtocol = Literal["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"]
KafkaSaslMechanism = Literal["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"]
KafkaTlsMinimumVersion = Literal["TLSv1.3", "TLSv1.2"]

SECURITY_PROTOCOLS: tuple[str, ...] = get_args(KafkaSecurityProtocol)
SASL_MECHANISMS: tuple[str, ...] = get_args(KafkaSaslMechanism)
_TLS_VERSIONS: dict[str, ssl.TLSVersion] = {
    "TLSv1.3": ssl.TLSVersion.TLSv1_3,
    "TLSv1.2": ssl.TLSVersion.TLSv1_2,
}
_TLS_PROTOCOLS = frozenset({"SSL", "SASL_SSL"})
_SASL_PROTOCOLS = frozenset({"SASL_PLAINTEXT", "SASL_SSL"})


class KafkaSecurityError(ValueError):
    """The Kafka security configuration is inconsistent or unusable."""


@dataclass(frozen=True, repr=False)
class KafkaSecurity:
    """Validated transport-security options for one Kafka cluster."""

    protocol: str = "PLAINTEXT"
    sasl_mechanism: str | None = None
    sasl_username: str | None = None
    sasl_password: SecretStr | None = field(default=None, compare=False)
    ssl_cafile: str | None = None
    ssl_certfile: str | None = None
    ssl_keyfile: str | None = None
    ssl_key_password: SecretStr | None = field(default=None, compare=False)
    ssl_check_hostname: bool = True
    # TLS 1.3 unless the broker cannot negotiate it (some managed services).
    ssl_minimum_version: str = "TLSv1.3"

    def __post_init__(self) -> None:
        protocol = self.protocol.upper()
        if protocol not in SECURITY_PROTOCOLS:
            raise KafkaSecurityError(
                f"unsupported Kafka security protocol {self.protocol!r}; "
                f"expected one of {', '.join(SECURITY_PROTOCOLS)}"
            )
        object.__setattr__(self, "protocol", protocol)
        uses_sasl = protocol in _SASL_PROTOCOLS
        uses_tls = protocol in _TLS_PROTOCOLS

        if uses_sasl:
            if self.sasl_mechanism not in SASL_MECHANISMS:
                raise KafkaSecurityError(
                    f"{protocol} requires a SASL mechanism: one of {', '.join(SASL_MECHANISMS)}"
                )
            if not self.sasl_username:
                raise KafkaSecurityError(f"{protocol} requires a SASL username")
            if self.sasl_password is None or not self.sasl_password.get_secret_value():
                raise KafkaSecurityError(f"{protocol} requires a SASL password")
            if protocol == "SASL_PLAINTEXT" and self.sasl_mechanism == "PLAIN":
                raise KafkaSecurityError(
                    "SASL PLAIN over SASL_PLAINTEXT would send the password unencrypted; "
                    "use SASL_SSL, or a SCRAM mechanism"
                )
        elif (
            self.sasl_mechanism is not None
            or self.sasl_username is not None
            or self.sasl_password is not None
        ):
            # Credentials that would be silently ignored give a false sense of
            # security: refuse them instead.
            raise KafkaSecurityError(
                f"SASL settings are set but the security protocol {protocol} does not use SASL"
            )

        tls_files = (self.ssl_cafile, self.ssl_certfile, self.ssl_keyfile)
        if not uses_tls:
            if any(tls_files) or self.ssl_key_password is not None:
                raise KafkaSecurityError(
                    f"TLS files are set but the security protocol {protocol} does not use TLS"
                )
            if not self.ssl_check_hostname:
                raise KafkaSecurityError(
                    "ssl_check_hostname=false only applies to the SSL and SASL_SSL protocols"
                )
        if bool(self.ssl_certfile) != bool(self.ssl_keyfile):
            raise KafkaSecurityError(
                "a client certificate needs both the certificate and the private key file"
            )
        if self.ssl_key_password is not None and not self.ssl_keyfile:
            raise KafkaSecurityError("a private key password needs a private key file")
        if self.ssl_minimum_version not in _TLS_VERSIONS:
            raise KafkaSecurityError(
                f"unsupported minimum TLS version {self.ssl_minimum_version!r}; "
                f"expected one of {', '.join(_TLS_VERSIONS)}"
            )

    # ------------------------------------------------------------------ views
    @property
    def uses_tls(self) -> bool:
        return self.protocol in _TLS_PROTOCOLS

    @property
    def uses_sasl(self) -> bool:
        return self.protocol in _SASL_PROTOCOLS

    def describe(self) -> str:
        """A log-safe summary: never contains a password or key material."""
        parts = [self.protocol]
        if self.uses_sasl:
            parts.append(f"sasl={self.sasl_mechanism}")
        if self.uses_tls:
            parts.append("ca=" + ("custom" if self.ssl_cafile else "system"))
            parts.append("client_cert=" + ("yes" if self.ssl_certfile else "no"))
            parts.append("hostname_check=" + ("on" if self.ssl_check_hostname else "OFF"))
            parts.append(f"min_tls={self.ssl_minimum_version}")
        return " ".join(parts)

    def __repr__(self) -> str:
        return f"KafkaSecurity({self.describe()})"

    __str__ = __repr__

    # -------------------------------------------------------------- clients
    def ssl_context(self) -> ssl.SSLContext:
        """Build a verifying TLS context from the configured files.

        Without a CA file the system trust store is used (managed Kafka with a
        public CA). Verification is never disabled; only the hostname check can
        be turned off, and settings refuse that outside development/test.
        """
        if not self.uses_tls:
            raise KafkaSecurityError(f"{self.protocol} does not use TLS")
        for label, path in (
            ("CA", self.ssl_cafile),
            ("client certificate", self.ssl_certfile),
            ("client key", self.ssl_keyfile),
        ):
            if path and not Path(path).is_file():
                # The path is configuration, not a secret; the contents are never read here.
                raise KafkaSecurityError(f"Kafka TLS {label} file does not exist: {path}")
        context = ssl.create_default_context(ssl.Purpose.SERVER_AUTH, cafile=self.ssl_cafile)
        context.minimum_version = _TLS_VERSIONS[self.ssl_minimum_version]
        context.check_hostname = self.ssl_check_hostname
        context.verify_mode = ssl.CERT_REQUIRED
        if self.ssl_certfile and self.ssl_keyfile:
            context.load_cert_chain(
                self.ssl_certfile,
                self.ssl_keyfile,
                password=(
                    self.ssl_key_password.get_secret_value()
                    if self.ssl_key_password is not None
                    else None
                ),
            )
        return context

    def client_kwargs(self) -> dict[str, Any]:
        """Keyword arguments for ``AIOKafkaProducer``/``Consumer``/``AdminClient``.

        Every Kafka client in the application is built with ``**client_kwargs()``
        (a test enforces this), so producers, consumers and topic administration
        always share one security posture. A fresh TLS context is built per call.
        """
        kwargs: dict[str, Any] = {"security_protocol": self.protocol}
        if self.uses_tls:
            kwargs["ssl_context"] = self.ssl_context()
        if self.uses_sasl:
            assert self.sasl_password is not None  # validated in __post_init__
            kwargs["sasl_mechanism"] = self.sasl_mechanism
            kwargs["sasl_plain_username"] = self.sasl_username
            kwargs["sasl_plain_password"] = self.sasl_password.get_secret_value()
        return kwargs


PLAINTEXT = KafkaSecurity()


def security_from_settings(settings: Settings) -> KafkaSecurity:
    """Build the process-wide Kafka security options from validated settings."""
    return KafkaSecurity(
        protocol=settings.kafka_security_protocol,
        sasl_mechanism=settings.kafka_sasl_mechanism,
        sasl_username=settings.kafka_sasl_username,
        sasl_password=settings.kafka_sasl_password,
        ssl_cafile=settings.kafka_ssl_cafile,
        ssl_certfile=settings.kafka_ssl_certfile,
        ssl_keyfile=settings.kafka_ssl_keyfile,
        ssl_key_password=settings.kafka_ssl_key_password,
        ssl_check_hostname=settings.kafka_ssl_check_hostname,
        ssl_minimum_version=settings.kafka_ssl_minimum_version,
    )


def kafka_security_problem(settings: Settings) -> str | None:
    """Pre-flight check for Kafka processes: ``None`` or a log-safe reason.

    Builds the client options once (password present, TLS files readable) so a
    worker exits with a clear message instead of failing inside a client.
    """
    try:
        security_from_settings(settings).client_kwargs()
    except (KafkaSecurityError, OSError, ssl.SSLError) as exc:
        return f"Kafka security configuration is unusable: {exc}"
    return None
