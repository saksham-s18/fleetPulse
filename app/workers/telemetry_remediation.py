"""Event-time remediation CLI.

Dry run (the default; read-only)::

    python -m app.workers.telemetry_remediation

Execute (requires both flags)::

    python -m app.workers.telemetry_remediation --execute --confirm \\
        --operator "jane.doe" --reason "INC-123 legacy future timestamps"

Validate the database constraint once no row violates it::

    python -m app.workers.telemetry_remediation --validate-constraint --confirm

The summary is printed as one JSON document on stdout. Exit codes: 0 success
(or a dry run), 1 failure, 2 usage error, 3 incomplete (``--max-batches``
reached or rows locked; rerun to continue), 4 constraint still violated,
130 interrupted. See ``app.services.telemetry_remediation`` for guarantees.
"""

from __future__ import annotations

import argparse
import asyncio
import getpass
import json
import logging
import sys
from collections.abc import Sequence

from app.core.config import Settings, get_settings
from app.core.logging import configure_logging
from app.infrastructure.database import create_engine, create_session_factory
from app.infrastructure.redis import RedisClient
from app.services.telemetry_remediation import (
    DEFAULT_BATCH_SIZE,
    MAX_BATCH_SIZE,
    RemediationError,
    RemediationOptions,
    TelemetryRemediation,
)

logger = logging.getLogger(__name__)

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_USAGE = 2
EXIT_INCOMPLETE = 3
EXIT_CONSTRAINT_VIOLATED = 4
EXIT_INTERRUPTED = 130


def _positive(value: str) -> int:
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return number


def _batch_size(value: str) -> int:
    number = _positive(value)
    if number > MAX_BATCH_SIZE:
        raise argparse.ArgumentTypeError(f"must be at most {MAX_BATCH_SIZE}")
    return number


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m app.workers.telemetry_remediation",
        description="Quarantine future-dated legacy telemetry and repair derived state.",
    )
    parser.add_argument("--execute", action="store_true", help="make changes (needs --confirm)")
    parser.add_argument("--confirm", action="store_true", help="confirm a mutating action")
    parser.add_argument(
        "--validate-constraint",
        action="store_true",
        help="run VALIDATE CONSTRAINT on ck_gps_telemetry_recorded_at_not_future (needs --confirm)",
    )
    parser.add_argument(
        "--batch-size",
        type=_batch_size,
        default=DEFAULT_BATCH_SIZE,
        help=f"rows per transaction, 1..{MAX_BATCH_SIZE}",
    )
    parser.add_argument("--max-batches", type=_positive, default=None)
    parser.add_argument("--skip-redis", action="store_true", help="do not scan or repair Redis")
    parser.add_argument("--operator", default=None, help="recorded in the run and audit log")
    parser.add_argument("--reason", default=None, help="recorded in the run and audit log")
    parser.add_argument("--log-level", default=None)
    return parser


async def _run(args: argparse.Namespace, settings: Settings) -> tuple[int, dict[str, object]]:
    engine = create_engine(settings)
    redis_client = RedisClient(settings) if settings.redis_enabled and not args.skip_redis else None
    try:
        options = RemediationOptions(
            max_future_skew_seconds=settings.gps_max_future_skew_seconds,
            batch_size=args.batch_size,
            max_batches=args.max_batches,
            repair_redis=redis_client is not None,
            operator=args.operator or getpass.getuser(),
            reason=args.reason,
        )
        remediation = TelemetryRemediation(
            session_factory=create_session_factory(engine),
            redis_client=redis_client.client if redis_client is not None else None,
            redis_prefix=settings.redis_key_prefix,
            options=options,
        )
        if args.validate_constraint:
            validated = await remediation.validate_constraint()
            return (EXIT_OK if validated else EXIT_CONSTRAINT_VIOLATED), {
                "action": "validate_constraint",
                "validated": validated,
            }
        if not args.execute:
            report = await remediation.preview()
            return EXIT_OK, {"action": "dry_run", **report.as_dict()}
        report = await remediation.execute()
        code = EXIT_OK if report.complete else EXIT_INCOMPLETE
        return code, {"action": "execute", **report.as_dict()}
    finally:
        if redis_client is not None:
            await redis_client.close()
        await engine.dispose()


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if (args.execute or args.validate_constraint) and not args.confirm:
        parser.print_usage(sys.stderr)
        print("error: --execute and --validate-constraint require --confirm", file=sys.stderr)
        return EXIT_USAGE
    if args.execute and args.validate_constraint:
        print("error: run --execute and --validate-constraint separately", file=sys.stderr)
        return EXIT_USAGE
    if args.confirm and not (args.execute or args.validate_constraint):
        print("error: --confirm without --execute or --validate-constraint", file=sys.stderr)
        return EXIT_USAGE

    settings = get_settings()
    configure_logging(args.log_level or settings.log_level)
    try:
        code, summary = asyncio.run(_run(args, settings))
    except KeyboardInterrupt:
        logger.warning("Remediation interrupted; it is safe to rerun to continue")
        return EXIT_INTERRUPTED
    except RemediationError as exc:
        logger.error("Remediation failed: %s", exc)
        return EXIT_FAILED
    print(json.dumps(summary, default=str, sort_keys=True))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
