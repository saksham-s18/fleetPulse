"""Demo data for an organization that exists: ``python -m simulator.demo``.

``seed`` creates it, ``check`` looks whether it is whole and inside its organization,
``traffic`` lets its vehicles drive and ``reset`` removes it. docs/local.md has the
commands for the local installation.
"""

from __future__ import annotations

import argparse
import asyncio
import getpass
import os
import sys
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID

from sqlalchemy.exc import SQLAlchemyError

from app.core.config import Settings, get_settings
from app.core.logging import configure_logging
from app.infrastructure.database import create_engine, create_session_factory
from app.infrastructure.redis import create_redis_client
from app.repositories.live_location import LiveLocationRepository, LiveLocationStoreError
from simulator.api import ApiError
from simulator.cli import DEFAULT_API_URL, INGESTION_PATH, PASSWORD_VARIABLE
from simulator.cli import _install_shutdown_handlers as install_shutdown_handlers
from simulator.demo.account import Account, Membership, confirmed, require_membership
from simulator.demo.check import problems, summary
from simulator.demo.records import DemoError, DemoRecords
from simulator.demo.reset import reset
from simulator.demo.seed import Seeder
from simulator.demo.store import DemoStore
from simulator.demo.traffic import INTERVAL_SECONDS, NoDemoError, drive
from simulator.transport import HttpEventPublisher, TransportError


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m simulator.demo", description=__doc__)
    parser.add_argument("--api-url", default=DEFAULT_API_URL, help="default: %(default)s")
    parser.add_argument(
        "--state",
        type=Path,
        required=True,
        metavar="FOLDER",
        help="where the device tokens for the traffic are kept; nobody else may read it",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    account = argparse.ArgumentParser(add_help=False)
    account.add_argument(
        "--email",
        required=True,
        help=f"your account; the password is asked for or read from ${PASSWORD_VARIABLE}",
    )
    account.add_argument(
        "--organization", metavar="ID", help="needed only if you are in several organizations"
    )
    commands.add_parser("seed", parents=[account], help="create the demo data, once")
    commands.add_parser("check", parents=[account], help="count and check it; changes nothing")
    remove = commands.add_parser("reset", parents=[account], help="remove it, and nothing else")
    remove.add_argument(
        "--confirm", metavar="NAME", help="the organization's name, instead of being asked for it"
    )
    traffic = commands.add_parser("traffic", help="let the vehicles drive until stopped")
    traffic.add_argument(
        "--interval", type=float, default=INTERVAL_SECONDS, help="seconds (default: %(default)s)"
    )
    return parser


@dataclass(frozen=True, slots=True)
class _Connection:
    account: Account
    organization: Membership
    records: DemoRecords
    store: DemoStore
    live: LiveLocationRepository


@asynccontextmanager
async def _connected(args: argparse.Namespace, settings: Settings) -> AsyncIterator[_Connection]:
    password = os.environ.get(PASSWORD_VARIABLE) or getpass.getpass("Password: ")
    account = Account(args.api_url, args.email, password)
    organization = await account.open(args.organization)
    print(f"Organization: {organization.name} ({organization.organization_id})")
    engine = create_engine(settings)
    redis = create_redis_client(settings)
    try:
        factory = create_session_factory(engine)
        await require_membership(factory, organization.organization_id, account.user_id)
        yield _Connection(
            account,
            organization,
            DemoRecords(factory, organization.organization_id, account.user_id),
            DemoStore(args.state),
            LiveLocationRepository(redis, prefix=settings.redis_key_prefix),
        )
    finally:
        await redis.aclose()
        await engine.dispose()


async def _seed(args: argparse.Namespace, settings: Settings) -> int:
    def publisher(tokens: dict[UUID, str]) -> HttpEventPublisher:
        return HttpEventPublisher(_ingestion(args), device_tokens=tokens)

    async with _connected(args, settings) as demo:
        created = await Seeder(demo.account, demo.records, demo.store, publisher).run()
        print("The demo data is complete." if created else "The demo data was already there.")
        return await _show(demo)


async def _check(args: argparse.Namespace, settings: Settings) -> int:
    async with _connected(args, settings) as demo:
        return await _show(demo)


async def _show(demo: _Connection) -> int:
    if await demo.records.current() is None:
        print("This organization has no demo data.")
        return 0
    _print_counts(await summary(demo.records))
    found = await problems(demo.records)
    for problem in found:
        print(f"PROBLEM: {problem}")
    if not found:
        print("\nChecked: everything is connected, and nothing touches another organization.")
    return 1 if found else 0


async def _reset(args: argparse.Namespace, settings: Settings) -> int:
    async with _connected(args, settings) as demo:
        if await demo.records.current() is None:
            demo.store.forget(demo.organization.organization_id)
            print("This organization has no demo data. Nothing was removed.")
            return 0
        _print_counts(await summary(demo.records))
        print(
            "\nThis removes the demo data listed above, and what you added to it, such as\n"
            "service records of demo vehicles. Your organization, its members, your own\n"
            "records and the audit log stay."
        )
        if not confirmed(demo.organization.name, args.confirm):
            print("That is not the name. Nothing was removed.")
            return 1
        result = await reset(demo.records, demo.store, demo.live)
        print("\nRemoved:")
        _print_counts(result.removed)
        for item in result.kept:
            print(f"Kept, because your own records use it: {item}")
        return 0


async def _traffic(args: argparse.Namespace) -> int:
    if args.interval < 1:
        raise DemoError("--interval must be at least 1: a device may report 120 times a minute.")
    stop_event = asyncio.Event()
    restore = install_shutdown_handlers(stop_event)
    try:
        stats = await drive(
            DemoStore(args.state),
            lambda tokens: HttpEventPublisher(_ingestion(args), device_tokens=tokens),
            interval_seconds=args.interval,
            stop_event=stop_event,
        )
    finally:
        restore()
    print(f"Traffic stopped: {stats.events_sent} positions sent, {stats.events_failed} failed.")
    return 0


def _ingestion(args: argparse.Namespace) -> str:
    return f"{args.api_url.rstrip('/')}{INGESTION_PATH}"


def _print_counts(counts: dict[str, int]) -> None:
    for label, count in counts.items():
        print(f"{count:>7}  {label}")


async def _run(args: argparse.Namespace) -> int:
    if args.command == "traffic":
        return await _traffic(args)
    settings = get_settings()
    if settings.app_env in ("staging", "production"):
        raise DemoError(f"Demo data does not belong into {settings.app_env}.")
    command = {"seed": _seed, "check": _check, "reset": _reset}[args.command]
    return await command(args, settings)


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    configure_logging("INFO" if args.command == "traffic" else "WARNING")
    try:
        return asyncio.run(_run(args))
    except (ApiError, DemoError, NoDemoError, TransportError, ValueError) as exc:
        print(exc, file=sys.stderr)
    except SQLAlchemyError as exc:
        # Its text can contain the statement's values.
        print(f"The database refused the work: {type(exc).__name__}", file=sys.stderr)
    except LiveLocationStoreError:
        print("Redis cannot be reached. Nothing was removed; try again.", file=sys.stderr)
    except KeyboardInterrupt:
        print("Interrupted. The same command continues.", file=sys.stderr)
        return 130
    return 1
