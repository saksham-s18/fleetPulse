"""Command line for the shipment-intelligence demo scenarios.

Examples::

    python -m simulator.scenario_cli list
    python -m simulator.scenario_cli run --scenario all --seed 7 --token "$TOKEN"
    python -m simulator.scenario_cli verify --manifest demo-manifest.json --token "$TOKEN"
    python -m simulator.scenario_cli cleanup --manifest demo-manifest.json --token "$TOKEN"

``run`` needs the API, Kafka, the GPS worker and the evaluation worker; the
``inactivity`` scenario's outcome also needs the alert monitor (its sweep).
The token must belong to a user with ``fleet_admin`` (create objects, ingest).
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
from collections.abc import Sequence
from pathlib import Path

from app.core.logging import configure_logging
from simulator.api import ApiClient, ApiError
from simulator.scenario_runner import Manifest, ScenarioRunner, cleanup, verify
from simulator.scenarios import NAMES, build
from simulator.transport import DryRunPublisher, EventPublisher, HttpEventPublisher, TransportError

DEFAULT_API_URL = "http://127.0.0.1:8000"
DEFAULT_MANIFEST = "demo-manifest.json"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m simulator.scenario_cli",
        description="Deterministic shipment-intelligence demo scenarios (demo data only).",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("list", help="describe the scenarios")

    def common(command: argparse.ArgumentParser) -> None:
        command.add_argument("--api-url", default=DEFAULT_API_URL)
        command.add_argument(
            "--token",
            default=os.environ.get("FLEETPULSE_TOKEN"),
            help="fleet_admin access token (default: $FLEETPULSE_TOKEN)",
        )
        command.add_argument("--manifest", type=Path, default=Path(DEFAULT_MANIFEST))
        command.add_argument("--log-level", default="INFO")

    run = sub.add_parser("run", help="create demo objects and replay the timelines")
    common(run)
    run.add_argument(
        "--scenario",
        action="append",
        choices=[*NAMES, "all"],
        help="scenario to run (repeatable; default: all)",
    )
    run.add_argument("--seed", type=int, default=7)
    run.add_argument("--copies", type=int, default=1, help="run each scenario N times")
    run.add_argument(
        "--fleet-size", type=int, default=5, help="vehicles in the multi_vehicle scenario"
    )
    run.add_argument(
        "--dry-run", action="store_true", help="log the GPS events instead of creating anything"
    )
    verify_parser = sub.add_parser("verify", help="check the outcomes of a run")
    common(verify_parser)
    verify_parser.add_argument(
        "--include-monitor",
        action="store_true",
        help="also check outcomes that need the alert monitor's sweep",
    )
    cleanup_parser = sub.add_parser("cleanup", help="retire the objects a run created")
    common(cleanup_parser)
    return parser


async def _run(args: argparse.Namespace) -> int:
    logger = logging.getLogger("simulator.scenarios")
    if args.command == "list":
        for name in NAMES:
            scenario = build(name, seed=0, fleet_size=3)
            expectation = scenario.journeys[0].expectation
            print(f"{name:20} {scenario.description}  [{expectation.notes}]")
        return 0

    names = (
        list(NAMES)
        if not getattr(args, "scenario", None) or "all" in args.scenario
        else (args.scenario)
    )
    if args.command == "run" and args.dry_run:
        dry = DryRunPublisher()
        for name in names:
            for copy in range(args.copies):
                scenario = build(name, seed=args.seed, copy=copy, fleet_size=args.fleet_size)
                print(
                    f"{name}: {sum(len(j.fixes) for j in scenario.journeys)} fixes, "
                    f"{len(scenario.journeys)} vehicle(s)"
                )
        await dry.close()
        return 0

    api = ApiClient(args.api_url, access_token=args.token)
    if args.command == "run":
        if args.copies < 1 or args.fleet_size < 1:
            raise SystemExit("--copies and --fleet-size must be at least 1")
        publisher: EventPublisher = HttpEventPublisher(
            f"{args.api_url.rstrip('/')}/api/v1/locations", access_token=args.token
        )
        runner = ScenarioRunner(api, publisher, api_url=args.api_url, seed=args.seed)
        try:
            manifest = await runner.run(
                names, copies=args.copies, fleet_size=args.fleet_size, manifest=args.manifest
            )
        except (ApiError, TransportError, TimeoutError) as exc:
            logger.error("Run failed: %s (manifest: %s)", exc, args.manifest)
            return 1
        finally:
            await publisher.close()
        logger.info(
            "Run %s created %d journey(s); manifest written to %s",
            manifest.run_id,
            len(manifest.journeys),
            args.manifest,
        )
        return 0

    manifest = Manifest.load(args.manifest)
    if args.command == "verify":
        verdicts = await verify(api, manifest, include_monitor=args.include_monitor)
        for verdict in verdicts:
            state = "SKIP" if verdict.skipped else ("PASS" if verdict.ok else "FAIL")
            detail = "; ".join(verdict.problems)
            print(f"{state} {verdict.scenario}#{verdict.index} {detail}")
        return 0 if all(verdict.ok for verdict in verdicts) else 1

    problems = await cleanup(api, manifest)
    for problem in problems:
        logger.error("Cleanup: %s", problem)
    logger.info("Retired %d journey(s) of run %s", len(manifest.journeys), manifest.run_id)
    return 0 if not problems else 1


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    configure_logging(getattr(args, "log_level", "INFO"))
    return asyncio.run(_run(args))


if __name__ == "__main__":
    raise SystemExit(main())
