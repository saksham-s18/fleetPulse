"""Kafka topic provisioning and ACL planning (operator tool, not a runtime process).

Runtime processes only *verify* topics in staging/production
(``KAFKA_TOPIC_CONFIG_MODE=verify``). Creating topics and changing their
configuration is done here, with a separate administrative principal::

    python -m app.workers.kafka_topic_admin plan        # read-only (default)
    python -m app.workers.kafka_topic_admin apply       # create + safe changes
    python -m app.workers.kafka_topic_admin apply --approve-data-loss gps.events

``apply`` creates missing topics and applies ``safe`` and ``availability``
changes. A ``data-loss`` change (shorter retention, lower
``min.insync.replicas``) is applied only to topics named with
``--approve-data-loss``; otherwise nothing is changed on that topic and the
command exits 3. Partition and replication-factor mismatches are never fixed.

ACLs for a role, as ``kafka-acls.sh`` commands or a Strimzi ``KafkaUser`` fragment::

    python -m app.workers.kafka_topic_admin acls --role gps-worker \\
        --principal User:fleetpulse-gps-worker [--format strimzi]

The Kafka connection uses the usual ``KAFKA_*`` settings (protocol, SASL,
TLS); point ``KAFKA_SASL_USERNAME``/``KAFKA_SASL_PASSWORD`` at the
topic-admin principal. Output is one JSON document on stdout (``acls``:
shell commands, or JSON for Strimzi). Exit codes: 0 success, 1 failure, 2 usage error,
3 approval required or drift found (``plan --check``).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import shlex
import sys
from collections.abc import Sequence
from typing import Any

from app.core.config import Settings, get_settings
from app.core.logging import configure_logging
from app.infrastructure.kafka_acls import ROLES, kafka_acls_arguments, role_acls, strimzi_acls
from app.infrastructure.kafka_security import kafka_security_problem
from app.infrastructure.kafka_topics import (
    TopicApprovalRequiredError,
    TopicConfigurationError,
    TopicPlan,
    TopicSpec,
    admin_client,
    apply_plan,
    dlq_topic_policy,
    gps_topic_policy,
    plan_topic,
)

logger = logging.getLogger(__name__)

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_USAGE = 2
EXIT_APPROVAL_REQUIRED = 3


def managed_topics(settings: Settings) -> list[TopicSpec]:
    """Every topic FleetPulse owns, with its full durability contract."""
    gps, dlq = gps_topic_policy(settings), dlq_topic_policy(settings)
    shape = {
        "partitions": settings.kafka_gps_partitions,
        "replication_factor": settings.kafka_gps_replication_factor,
    }
    return [
        TopicSpec(settings.kafka_gps_topic, **shape, min_insync_replicas=gps.min_insync_replicas,
                  retention_ms=gps.retention_ms),
        TopicSpec(settings.kafka_gps_dlq_topic, **shape,
                  min_insync_replicas=dlq.min_insync_replicas, retention_ms=dlq.retention_ms),
        TopicSpec(settings.kafka_evaluation_dlq_topic, **shape,
                  min_insync_replicas=dlq.min_insync_replicas, retention_ms=dlq.retention_ms),
    ]  # fmt: skip


def _plan_json(plan: TopicPlan) -> dict[str, Any]:
    return {
        "topic": plan.spec.name,
        "exists": plan.exists,
        "in_sync": plan.in_sync,
        "shape_problems": list(plan.shape_problems),
        "changes": [
            {
                "key": c.key,
                "current": c.current,
                "desired": c.desired,
                "risk": c.risk.value,
                "reason": c.reason,
            }
            for c in plan.changes
        ],
        "summary": plan.describe(),
    }


async def run_topics(
    settings: Settings, *, apply: bool, approved: set[str], check: bool = False
) -> tuple[int, dict[str, Any]]:
    specs = managed_topics(settings)
    unknown = approved - {spec.name for spec in specs}
    if unknown:
        return EXIT_USAGE, {"error": f"--approve-data-loss names unknown topics: {sorted(unknown)}"}
    admin = admin_client(
        settings.kafka_bootstrap_servers, settings.kafka_security(), "fleetpulse-topic-admin"
    )
    await admin.start()
    try:
        plans = [await plan_topic(admin, spec) for spec in specs]
        report: dict[str, Any] = {
            "action": "apply" if apply else "plan",
            "topics": [_plan_json(plan) for plan in plans],
        }
        if not apply:
            drift = any(not plan.in_sync for plan in plans)
            return (EXIT_APPROVAL_REQUIRED if check and drift else EXIT_OK), report

        code = EXIT_OK
        results: dict[str, str] = {}
        for plan in plans:
            name = plan.spec.name
            try:
                outcome = await apply_plan(
                    admin, plan, create=True, approve_data_loss=name in approved
                )
                results[name] = outcome.value
            except TopicApprovalRequiredError as exc:
                results[name] = "approval_required"
                logger.error("%s", exc)
                code = max(code, EXIT_APPROVAL_REQUIRED)
            except TopicConfigurationError as exc:
                results[name] = "failed"
                logger.error("%s", exc)
                code = EXIT_FAILED
        report["results"] = results
        return code, report
    finally:
        await admin.close()


def render_acls(settings: Settings, role: str, principal: str, fmt: str) -> str:
    rules = role_acls(settings, role)
    if fmt == "strimzi":
        # JSON is valid YAML: paste under KafkaUser.spec (no YAML dependency).
        document = {"authorization": {"type": "simple", "acls": strimzi_acls(rules)}}
        return json.dumps(document, indent=2) + "\n"
    lines = [
        'kafka-acls.sh --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN_CONFIG" '
        + shlex.join(arguments)
        for arguments in kafka_acls_arguments(principal, rules)
    ]
    return "\n".join(lines) + "\n"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m app.workers.kafka_topic_admin",
        description="Provision FleetPulse Kafka topics and print least-privilege ACLs.",
    )
    parser.add_argument("--log-level", default=None)
    sub = parser.add_subparsers(dest="command")
    plan = sub.add_parser("plan", help="show differences (read-only)")
    plan.add_argument(
        "--check", action="store_true", help="exit 3 when any topic is missing or differs"
    )
    apply = sub.add_parser("apply", help="create missing topics and apply safe changes")
    apply.add_argument(
        "--approve-data-loss",
        action="append",
        default=[],
        metavar="TOPIC",
        help="also apply data-loss changes (shorter retention, lower min.insync.replicas) "
        "to TOPIC; repeat per topic",
    )
    acls = sub.add_parser("acls", help="print the ACLs of one role")
    acls.add_argument("--role", required=True, choices=ROLES)
    acls.add_argument("--principal", required=True, help="e.g. User:fleetpulse-gps-worker")
    acls.add_argument("--format", choices=("kafka-acls", "strimzi"), default="kafka-acls")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    command = args.command or "plan"
    settings = get_settings()
    configure_logging(args.log_level or settings.log_level)

    if command == "acls":
        if not args.principal.startswith("User:"):
            print("error: --principal must look like User:<name>", file=sys.stderr)
            return EXIT_USAGE
        sys.stdout.write(render_acls(settings, args.role, args.principal, args.format))
        return EXIT_OK

    problem = kafka_security_problem(settings)
    if problem is not None:
        logger.error("%s", problem)
        return EXIT_FAILED
    try:
        code, report = asyncio.run(
            run_topics(
                settings,
                apply=command == "apply",
                approved=set(getattr(args, "approve_data_loss", [])),
                check=getattr(args, "check", False),
            )
        )
    except (TopicConfigurationError, OSError, TimeoutError) as exc:
        logger.error("Kafka topic administration failed: %s", exc)
        return EXIT_FAILED
    except Exception as exc:  # KafkaError and friends: log-safe, never a traceback with config
        logger.error("Kafka topic administration failed: %s: %s", type(exc).__name__, exc)
        return EXIT_FAILED
    print(json.dumps(report, sort_keys=True))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
