"""API-facing retention operations: status, preview, request, inspect, cancel.

Execution belongs to the retention worker (``app.services.retention_runner``);
this service only records intent and reads durable state. A real (deleting) run
requires ``RETENTION_ENABLED=true`` *and* an explicit ``confirm=true``; dry runs
and previews are always allowed because they never modify data.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.context import get_correlation_id
from app.core.exceptions import BadRequestError, ConflictError, NotFoundError
from app.models.enums import (
    RetentionPolicyName,
    RetentionPolicyStatus,
    RetentionRunStatus,
    RetentionTrigger,
)
from app.models.retention import RetentionRun, RetentionRunPolicy
from app.observability.tracing import current_traceparent
from app.repositories.retention import RetentionRepository
from app.schemas.dlq import CursorPage
from app.schemas.retention import (
    RetentionPolicyConfig,
    RetentionPreviewItem,
    RetentionPreviewRead,
    RetentionRunCreate,
    RetentionRunQuery,
    RetentionRunRead,
    RetentionRunSummary,
    RetentionStatusRead,
)
from app.security.context import current_actor_label, current_actor_user_id
from app.services.audit import AuditAction, AuditService
from app.services.keyset_cursor import decode_cursor, encode_cursor
from app.services.retention_policies import EXECUTORS, POLICY_ORDER, PolicyContext
from app.services.transactions import commit_session

#: Upper bound of a preview count per policy (the count stops there).
PREVIEW_CAP = 50_000
#: Claims of one run before the worker gives up on it.
MAX_RUN_ATTEMPTS = 5

_DAYS_SETTING: dict[RetentionPolicyName, str] = {
    RetentionPolicyName.GPS_TELEMETRY: "retention_gps_telemetry_days",
    RetentionPolicyName.ALERTS: "retention_alerts_days",
    RetentionPolicyName.AUDIT_EVENTS: "retention_audit_events_days",
    RetentionPolicyName.DLQ_MESSAGES: "retention_dlq_messages_days",
    RetentionPolicyName.REPLAY_JOBS: "retention_job_history_days",
    RetentionPolicyName.RETENTION_RUNS: "retention_job_history_days",
    RetentionPolicyName.NOTIFICATIONS: "retention_notifications_days",
}

_CATALOG: dict[RetentionPolicyName, tuple[str, tuple[str, ...]]] = {
    RetentionPolicyName.GPS_TELEMETRY: (
        "recorded_at (and received_at)",
        (
            "both recorded_at and received_at must be older than the cutoff",
            "the newest row of each vehicle is kept (configurable)",
            "rows whose event has an active DLQ replay are kept",
            "deferred while a queued/running replay job may read older telemetry",
        ),
    ),
    RetentionPolicyName.ALERTS: (
        "resolved_at",
        (
            "only resolved alerts; open/acknowledged alerts are never deleted",
            "alert_transitions are deleted with their alert",
        ),
    ),
    RetentionPolicyName.AUDIT_EVENTS: ("occurred_at", ("minimum period 30 days",)),
    RetentionPolicyName.NOTIFICATIONS: (
        "created_at",
        (
            "read and unread notifications alike",
            "notifications whose e-mail is still queued are kept",
            "e-mail deliveries are deleted with their notification",
        ),
    ),
    RetentionPolicyName.DLQ_MESSAGES: (
        "quarantined_at (and last activity)",
        (
            "only replayed or discarded messages; unresolved quarantines are kept",
            "messages with an active replay are kept",
            "replay history is deleted with its message",
        ),
    ),
    RetentionPolicyName.REPLAY_JOBS: ("finished_at", ("only completed/failed/cancelled jobs",)),
    RetentionPolicyName.RETENTION_RUNS: (
        "finished_at",
        ("only terminal runs; a run never deletes itself",),
    ),
}


def policy_days(settings: Settings, policy: RetentionPolicyName) -> int:
    return int(getattr(settings, _DAYS_SETTING[policy]))


def policy_action(settings: Settings, policy: RetentionPolicyName) -> str:
    if policy is RetentionPolicyName.GPS_TELEMETRY:
        return settings.retention_gps_telemetry_action
    return "delete"


def enabled_policies(settings: Settings) -> list[RetentionPolicyName]:
    """Policies with a non-zero period, in execution order."""
    return [policy for policy in POLICY_ORDER if policy_days(settings, policy) > 0]


def configured_policies(settings: Settings) -> list[RetentionPolicyConfig]:
    return [
        RetentionPolicyConfig(
            policy=policy,
            enabled=policy_days(settings, policy) > 0,
            retention_days=policy_days(settings, policy),
            action=policy_action(settings, policy),
            timestamp_column=_CATALOG[policy][0],
            protections=list(_CATALOG[policy][1]),
        )
        for policy in POLICY_ORDER
    ]


def build_run(
    settings: Settings,
    *,
    trigger: RetentionTrigger,
    dry_run: bool,
    policies: list[RetentionPolicyName],
    reason: str | None,
) -> RetentionRun:
    """A queued run with one pending progress row per policy (period snapshot)."""
    run_id = uuid4()
    run = RetentionRun(
        id=run_id,
        status=RetentionRunStatus.QUEUED,
        trigger=trigger,
        dry_run=dry_run,
        reason=reason,
        requested_by_user_id=current_actor_user_id(),
        requested_by_label=current_actor_label(),
        correlation_id=get_correlation_id(),
        trace_parent=current_traceparent(),
        max_attempts=MAX_RUN_ATTEMPTS,
    )
    ordered = [policy for policy in POLICY_ORDER if policy in set(policies)]
    run.policies = [
        RetentionRunPolicy(
            run_id=run_id,
            policy=policy,
            position=position,
            status=RetentionPolicyStatus.PENDING,
            retention_days=policy_days(settings, policy),
            action=policy_action(settings, policy),
            scanned=0,
            eligible=0,
            deleted=0,
            archived=0,
            protected=0,
            cascaded=0,
            batches=0,
            duration_seconds=0.0,
        )
        for position, policy in enumerate(ordered)
    ]
    return run


class RetentionService:
    def __init__(self, session: AsyncSession, *, settings: Settings) -> None:
        self._session = session
        self._settings = settings
        self._repo = RetentionRepository(session)
        self._audit = AuditService(session)

    async def status(self) -> RetentionStatusRead:
        active = await self._repo.active_run()
        last = await self._repo.latest_run()
        last_success = await self._repo.latest_run(status=RetentionRunStatus.SUCCEEDED)
        by_policy = await self._repo.last_completed_policies()
        return RetentionStatusRead(
            retention_enabled=self._settings.retention_enabled,
            interval_seconds=self._settings.retention_interval_seconds,
            batch_size=self._settings.retention_batch_size,
            max_batches_per_policy=self._settings.retention_max_batches_per_policy,
            dlq_payload_retention_days=self._settings.dlq_payload_retention_days,
            policies=configured_policies(self._settings),
            active_run=RetentionRunSummary.from_run(active) if active else None,
            last_run=RetentionRunSummary.from_run(last) if last else None,
            last_successful_run=(
                RetentionRunSummary.from_run(last_success) if last_success else None
            ),
            last_success_by_policy={policy.value: at for policy, at in by_policy.items()},
        )

    async def preview(self, policies: list[RetentionPolicyName] | None) -> RetentionPreviewRead:
        """Bounded, read-only count of what a run would remove *now*."""
        selected = self._select(policies)
        now = await self._session.scalar(select(func.now()))
        if now is None:  # pragma: no cover - PostgreSQL always answers now()
            now = datetime.now(UTC)
        items: list[RetentionPreviewItem] = []
        for policy in selected:
            days = policy_days(self._settings, policy)
            cutoff = now - timedelta(days=days)
            result = await EXECUTORS[policy].preview(
                self._session,
                PolicyContext(
                    run_id=uuid4(),
                    cutoff=cutoff,
                    cursor=None,
                    batch_size=1,
                    dry_run=True,
                    action=policy_action(self._settings, policy),
                    keep_latest_per_vehicle=(
                        self._settings.retention_gps_telemetry_keep_latest_per_vehicle
                    ),
                ),
                cap=PREVIEW_CAP,
            )
            items.append(
                RetentionPreviewItem(
                    policy=policy,
                    retention_days=days,
                    cutoff=cutoff,
                    eligible=result.eligible,
                    capped=result.capped,
                    oldest_candidate_at=result.oldest,
                    deferred_reason=result.deferred_reason,
                )
            )
        self._audit.record(
            AuditAction.RETENTION_PREVIEW,
            resource_type="retention",
            details={
                "policies": [policy.value for policy in selected],
                "eligible": {item.policy.value: item.eligible for item in items},
            },
        )
        await commit_session(self._session)
        return RetentionPreviewRead(generated_at=now, cap=PREVIEW_CAP, items=items)

    async def request_run(self, data: RetentionRunCreate) -> RetentionRunRead:
        if not data.dry_run and not self._settings.retention_enabled:
            raise ConflictError(
                "Retention is disabled (RETENTION_ENABLED=false); only dry runs are allowed."
            )
        selected = self._select(data.policies)
        run = build_run(
            self._settings,
            trigger=RetentionTrigger.MANUAL,
            dry_run=data.dry_run,
            policies=selected,
            reason=data.reason,
        )
        self._repo.add_run(run)
        self._audit.record(
            AuditAction.RETENTION_RUN_REQUEST,
            resource_type="retention_run",
            resource_id=run.id,
            details={
                "dry_run": data.dry_run,
                "policies": [policy.value for policy in selected],
                "reason": data.reason,
            },
        )
        # uq_retention_runs_active turns a second active run into a 409.
        await commit_session(self._session)
        return await self.get_run(run.id)

    async def list_runs(self, query: RetentionRunQuery) -> CursorPage[RetentionRunSummary]:
        rows, has_more = await self._repo.list_runs(
            status=query.status,
            dry_run=query.dry_run,
            before=decode_cursor(query.cursor),
            limit=query.limit,
        )
        next_cursor = encode_cursor(rows[-1].created_at, rows[-1].id) if has_more and rows else None
        return CursorPage(
            items=[RetentionRunSummary.from_run(row) for row in rows],
            next_cursor=next_cursor,
            has_more=has_more,
        )

    async def get_run(self, run_id: UUID) -> RetentionRunRead:
        self._session.expire_all()
        run = await self._repo.get_run(run_id)
        if run is None:
            raise NotFoundError("Retention run not found.")
        return RetentionRunRead.from_run(run)

    async def cancel_run(self, run_id: UUID) -> RetentionRunRead:
        run = await self._repo.get_run(run_id, for_update=True)
        if run is None:
            raise NotFoundError("Retention run not found.")
        previous = run.status
        if previous.is_terminal:
            await self._session.rollback()
            raise ConflictError(f"The retention run is already {previous.value}.")
        await self._repo.cancel_or_flag(run_id)
        self._audit.record(
            AuditAction.RETENTION_RUN_CANCEL,
            resource_type="retention_run",
            resource_id=run_id,
            details={"previous_status": previous.value},
        )
        await commit_session(self._session)
        return await self.get_run(run_id)

    def _select(self, policies: list[RetentionPolicyName] | None) -> list[RetentionPolicyName]:
        enabled = enabled_policies(self._settings)
        if policies is None:
            if not enabled:
                raise BadRequestError("No retention policy is enabled (every period is 0).")
            return enabled
        disabled = [policy.value for policy in policies if policy not in enabled]
        if disabled:
            raise BadRequestError(
                "These policies are disabled (period 0): " + ", ".join(sorted(disabled))
            )
        return [policy for policy in POLICY_ORDER if policy in set(policies)]


__all__ = [
    "MAX_RUN_ATTEMPTS",
    "PREVIEW_CAP",
    "RetentionService",
    "build_run",
    "configured_policies",
    "enabled_policies",
    "policy_action",
    "policy_days",
]
