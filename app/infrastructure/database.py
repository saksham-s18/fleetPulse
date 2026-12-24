"""Async SQLAlchemy engine, session factory and declarative base."""

import logging
from collections.abc import AsyncGenerator
from typing import Annotated, Any

from fastapi import Depends, Request
from sqlalchemy import MetaData, event, text
from sqlalchemy.engine.interfaces import Dialect, ExceptionContext
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase

from app.core.config import Settings
from app.observability.metrics import DATABASE_ERRORS, DB_POOL

logger = logging.getLogger(__name__)

# Stable constraint names keep Alembic migrations predictable.
NAMING_CONVENTION = {
    "ix": "ix_%(column_0_label)s",
    "uq": "uq_%(table_name)s_%(column_0_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}

POOL_RECYCLE_SECONDS = 1800


class Base(DeclarativeBase):
    """Declarative base for SQLAlchemy 2.x typed ORM models."""

    metadata = MetaData(naming_convention=NAMING_CONVENTION)


def create_engine(settings: Settings, *, api: bool = False) -> AsyncEngine:
    """Create the application's async engine.

    Creating an engine does not open a database connection. The engine should
    be created once per application process and disposed during shutdown.

    ``api=True`` applies the request-path session limits
    (``API_DB_STATEMENT_TIMEOUT_MS``, ``API_DB_IDLE_IN_TRANSACTION_TIMEOUT_MS``)
    to every connection; workers keep the server defaults because their batch
    statements are bounded by their own ``SET LOCAL`` timeouts.
    """
    connect_args: dict[str, object] = {"timeout": settings.db_connect_timeout_seconds}
    if api:
        connect_args["server_settings"] = api_server_settings(settings)
    engine = create_async_engine(
        settings.database_url.get_secret_value(),
        pool_size=settings.db_pool_size,
        max_overflow=settings.db_max_overflow,
        pool_timeout=settings.db_pool_timeout_seconds,
        pool_recycle=POOL_RECYCLE_SECONDS,
        pool_pre_ping=True,
        connect_args=connect_args,
    )
    # Exposed as fleetpulse_db_pool_connections{component="api"|"worker"}.
    DB_POOL.track(
        "api" if api else "worker",
        engine.pool,
        settings.db_pool_size + settings.db_max_overflow,
    )
    _count_errors(engine, "api" if api else "worker")
    return engine


def _error_kind(context: ExceptionContext) -> str:
    """A bounded label for a failed operation; never any text from the driver."""
    code = str(getattr(context.original_exception, "sqlstate", None) or "")
    if context.is_disconnect or isinstance(context.original_exception, OSError | TimeoutError):
        return "connection"
    if code.startswith("23"):
        return "constraint"  # often expected: a lost race that the caller handles
    if code == "57014":
        return "timeout"
    if code in {"40001", "40P01", "55P03"}:
        return "contention"
    if code.startswith(("08", "53", "57")):
        return "connection"
    return "other"


def _count_errors(engine: AsyncEngine, component: str) -> None:
    @event.listens_for(engine.sync_engine, "handle_error")
    def count(context: ExceptionContext) -> None:
        DATABASE_ERRORS.labels(component, _error_kind(context)).inc()

    # A refused or timed-out connection never reaches ``handle_error``: asyncpg
    # raises a plain OSError/TimeoutError for it.
    @event.listens_for(engine.sync_engine, "do_connect")
    def connect(
        dialect: Dialect, _record: Any, args: tuple[Any, ...], options: dict[str, Any]
    ) -> Any:
        try:
            return dialect.connect(*args, **options)
        except Exception:
            DATABASE_ERRORS.labels(component, "connection").inc()
            raise


def api_server_settings(settings: Settings) -> dict[str, str]:
    """PostgreSQL session parameters for API connections (0 = server default)."""
    return {
        "statement_timeout": str(settings.api_db_statement_timeout_ms),
        "idle_in_transaction_session_timeout": str(settings.api_db_idle_in_transaction_timeout_ms),
    }


def create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """Create an async session factory bound to the given engine."""
    return async_sessionmaker(
        bind=engine,
        expire_on_commit=False,
        autoflush=False,
    )


def get_database_engine(request: Request) -> AsyncEngine:
    """FastAPI dependency returning the application's shared engine."""
    engine: AsyncEngine = request.app.state.db_engine
    return engine


def get_session_factory(request: Request) -> async_sessionmaker[AsyncSession]:
    """FastAPI dependency returning the application's session factory."""
    session_factory: async_sessionmaker[AsyncSession] = request.app.state.db_session_factory
    return session_factory


async def get_db_session(
    session_factory: Annotated[async_sessionmaker[AsyncSession], Depends(get_session_factory)],
) -> AsyncGenerator[AsyncSession, None]:
    """Yield a request-scoped session and always close it.

    Transactions are not committed automatically; callers decide when to
    commit. Any exception rolls the session back before it is closed.
    """
    async with session_factory() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise


class DatabaseUnavailableError(Exception):
    """Raised when PostgreSQL cannot be reached during startup.

    Messages stay safe for logs: no URL, credentials or driver internals. The
    original exception is retained only as a cause.
    """


async def ensure_database_ready(engine: AsyncEngine) -> None:
    """Execute a trivial query or raise :class:`DatabaseUnavailableError`."""
    try:
        async with engine.connect() as connection:
            await connection.execute(text("SELECT 1"))
    except (SQLAlchemyError, OSError, TimeoutError) as exc:
        raise DatabaseUnavailableError("database readiness check failed") from exc


async def check_database(engine: AsyncEngine) -> bool:
    """Return ``True`` when PostgreSQL answers a simple query.

    Failures are logged by exception type only, so connection strings and
    driver details never leak into logs or health responses.
    """
    try:
        await ensure_database_ready(engine)
    except DatabaseUnavailableError as exc:
        cause = exc.__cause__
        logger.warning(
            "Database readiness check failed (%s)",
            type(cause if cause is not None else exc).__name__,
        )
        return False
    return True
