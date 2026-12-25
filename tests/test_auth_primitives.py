"""Unit tests for security primitives: permissions, tokens, hashing, limits."""

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import jwt
import pytest
from pydantic import ValidationError

from app.core.config import Settings
from app.security.email import InvalidEmailError, normalize_email
from app.security.passwords import (
    DUMMY_PASSWORD_HASH,
    hash_password,
    password_needs_rehash,
    verify_password,
)
from app.security.permissions import (
    ROLE_PERMISSIONS,
    SERVICE_PERMISSIONS,
    Permission,
    Role,
    permissions_for_roles,
)
from app.security.principal import Principal
from app.security.rate_limit import LoginRateLimiter
from app.security.tokens import (
    TokenError,
    create_access_token,
    decode_access_token,
    hash_refresh_token,
    new_refresh_token,
)
from app.services.audit import sanitize_details

SECRET = "unit-test-signing-secret-with-more-than-32-characters"


def make_settings(**overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "_env_file": None,
        "auth_enabled": True,
        "auth_jwt_secret": SECRET,
    }
    values.update(overrides)
    return Settings(**values)


def test_every_role_has_permissions_and_viewer_is_a_subset() -> None:
    viewer = ROLE_PERMISSIONS[Role.VIEWER]
    for role in Role:
        assert ROLE_PERMISSIONS[role]
        assert viewer <= ROLE_PERMISSIONS[role]

    assert Permission.ALERT_ACKNOWLEDGE in ROLE_PERMISSIONS[Role.ALERT_OPERATOR]
    assert Permission.ALERT_RESOLVE in ROLE_PERMISSIONS[Role.ALERT_OPERATOR]
    assert Permission.VEHICLE_WRITE not in ROLE_PERMISSIONS[Role.ALERT_OPERATOR]
    assert Permission.REPLAY_WRITE in ROLE_PERMISSIONS[Role.REPLAY_OPERATOR]
    assert Permission.USER_MANAGE in ROLE_PERMISSIONS[Role.FLEET_ADMIN]
    assert Permission.USER_MANAGE not in ROLE_PERMISSIONS[Role.VIEWER]
    assert Permission.USER_MANAGE not in SERVICE_PERMISSIONS
    assert Permission.GPS_INGEST in SERVICE_PERMISSIONS
    assert Permission.REPLAY_WRITE not in SERVICE_PERMISSIONS


def test_multi_role_permissions_are_a_union() -> None:
    combined = permissions_for_roles([Role.VIEWER, Role.REPLAY_OPERATOR])
    assert Permission.VEHICLE_READ in combined
    assert Permission.REPLAY_WRITE in combined


def test_password_hashing_uses_unique_salts_and_verifies() -> None:
    first = hash_password("correct-horse-battery-staple")
    second = hash_password("correct-horse-battery-staple")

    assert first != second
    assert first.startswith("$argon2id$")
    assert verify_password("correct-horse-battery-staple", first)
    assert not verify_password("wrong-password", first)
    assert not verify_password("anything", "not-a-hash")
    assert password_needs_rehash(first) is False
    assert password_needs_rehash("not-a-hash") is True
    assert DUMMY_PASSWORD_HASH.startswith("$argon2id$")


def test_access_tokens_round_trip_and_reject_tampering() -> None:
    settings = make_settings()
    user_id = uuid4()
    token, lifetime = create_access_token(user_id, token_version=3, settings=settings)

    claims = decode_access_token(token, settings)
    assert claims.user_id == user_id
    assert claims.token_version == 3
    assert lifetime == settings.auth_access_token_ttl_seconds

    with pytest.raises(TokenError):
        decode_access_token(token + "x", settings)
    with pytest.raises(TokenError):
        decode_access_token(token, make_settings(auth_jwt_secret=SECRET + "-other"))
    with pytest.raises(TokenError):
        decode_access_token(token, make_settings(auth_jwt_audience="another-api"))


def test_expired_and_wrong_type_tokens_are_rejected() -> None:
    settings = make_settings()
    now = datetime.now(UTC)
    expired = jwt.encode(
        {
            "sub": str(uuid4()),
            "iss": settings.auth_jwt_issuer,
            "aud": settings.auth_jwt_audience,
            "iat": now - timedelta(hours=2),
            "exp": now - timedelta(hours=1),
            "jti": "x",
            "typ": "access",
            "tv": 1,
        },
        SECRET,
        algorithm=settings.auth_jwt_algorithm,
    )
    refresh_typed = jwt.encode(
        {
            "sub": str(uuid4()),
            "iss": settings.auth_jwt_issuer,
            "aud": settings.auth_jwt_audience,
            "iat": now,
            "exp": now + timedelta(minutes=5),
            "jti": "x",
            "typ": "refresh",
            "tv": 1,
        },
        SECRET,
        algorithm=settings.auth_jwt_algorithm,
    )

    with pytest.raises(TokenError):
        decode_access_token(expired, settings)
    with pytest.raises(TokenError):
        decode_access_token(refresh_typed, settings)


def test_refresh_tokens_are_opaque_and_stored_as_digests() -> None:
    first = new_refresh_token()
    second = new_refresh_token()

    assert first != second
    assert len(first) > 40
    assert hash_refresh_token(first) == hash_refresh_token(first)
    assert hash_refresh_token(first) != hash_refresh_token(second)
    assert first not in hash_refresh_token(first)


def test_emails_are_trimmed_lower_cased_and_validated() -> None:
    assert normalize_email("  Ops@Example.COM ") == "ops@example.com"
    with pytest.raises(InvalidEmailError):
        normalize_email("not-an-email")
    with pytest.raises(InvalidEmailError):
        normalize_email("")


def test_principal_labels_are_stable_and_do_not_contain_email() -> None:
    user_id = uuid4()
    principal = Principal(
        user_id=user_id,
        email="secret@example.test",
        roles=(Role.VIEWER,),
        permissions=frozenset({Permission.VEHICLE_READ}),
    )
    assert principal.actor_label == f"user:{user_id}"
    assert "secret@example.test" not in (principal.actor_label or "")
    assert principal.has_permission(Permission.VEHICLE_READ)
    assert not principal.has_permission(Permission.VEHICLE_WRITE)


@pytest.mark.asyncio
async def test_limiter_counts_failures_in_a_sliding_window() -> None:
    now = [100.0]
    limiter = LoginRateLimiter(attempts=2, window_seconds=10.0, clock=lambda: now[0])

    assert await limiter.retry_after("key") is None
    await limiter.record_failure("key")
    assert await limiter.retry_after("key") is None
    await limiter.record_failure("key")
    retry_after = await limiter.retry_after("key")
    assert retry_after is not None and retry_after > 0

    now[0] += 11.0
    assert await limiter.retry_after("key") is None

    await limiter.record_failure("key")
    await limiter.reset("key")
    assert await limiter.retry_after("key") is None


@pytest.mark.asyncio
async def test_disabled_limiter_never_blocks() -> None:
    limiter = LoginRateLimiter(attempts=1, window_seconds=10.0, enabled=False)
    for _ in range(5):
        await limiter.record_failure("key")
    assert await limiter.retry_after("key") is None


@pytest.mark.parametrize(
    "kwargs",
    [
        {"app_env": "production", "auth_enabled": False, "auth_jwt_secret": SECRET},
        {"app_env": "staging", "auth_enabled": False, "auth_jwt_secret": SECRET},
        {
            "app_env": "production",
            "auth_jwt_secret": SECRET,
            "allowed_hosts": "api.example.com",
            "auth_session_cookie_secure": False,
        },
        {"auth_jwt_secret": "short"},
        {"auth_jwt_secret": "change-me-please-this-is-not-a-secret"},
        {
            "auth_access_token_ttl_seconds": 1000,
            "auth_refresh_token_ttl_seconds": 500,
        },
        {"auth_bootstrap_admin_email": "admin@example.test"},
        {"internal_service_token": "short"},
        {"metrics_auth_token": "short"},
    ],
)
def test_insecure_configuration_is_rejected(kwargs: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        make_settings(**kwargs)


def test_production_rejects_the_ephemeral_development_secret() -> None:
    with pytest.raises(ValidationError, match="AUTH_JWT_SECRET"):
        Settings(
            _env_file=None,
            app_env="production",
            auth_enabled=True,
            allowed_hosts="api.example.com",
        )


def test_production_accepts_an_explicit_strong_secret() -> None:
    settings = Settings(
        _env_file=None,
        app_env="production",
        auth_enabled=True,
        allowed_hosts="api.example.com",
        auth_jwt_secret=SECRET,
        # Kafka transport security is covered in tests/test_kafka_security.py.
        kafka_allow_plaintext=True,
    )
    assert settings.auth_enabled is True


def test_audit_details_are_sanitised_and_bounded() -> None:
    cleaned = sanitize_details(
        {
            "password": "hunter2",
            "token_hash": "digest",
            "nested": {"secret": "nope", "kept": "yes"},
            "long": "x" * 1000,
        }
    )
    assert cleaned == {"nested": {"kept": "yes"}, "long": "x" * 300}
