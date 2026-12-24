"""Scheduled reports: configuration, durable runs, recipients, failures."""

from __future__ import annotations

import asyncio
import csv
import gzip
import io
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from sqlalchemy import func, select, update
from sqlalchemy.orm import undefer

from app.models import (
    Notification,
    NotificationDelivery,
    Organization,
    OrganizationMembership,
    ReportRun,
    ReportSchedule,
)
from app.models.enums import (
    AlertSeverity,
    MembershipStatus,
    NotificationCategory,
    OrganizationStatus,
    ReportKind,
    ReportRunStatus,
)
from app.security.permissions import OrganizationRole, Permission
from app.services.analytics import reports as reports_module
from app.services.analytics.exports import EXPORTS, export_report
from app.services.analytics.reports import ReportRunner
from tests.integration.analytics_support import World, build_world
from tests.integration.tenancy_support import Actor, TenancyHarness, created

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

OWNER, ADMIN = OrganizationRole.OWNER, OrganizationRole.ADMIN
MANAGER, DISPATCHER = OrganizationRole.FLEET_MANAGER, OrganizationRole.DISPATCHER
ANALYST = OrganizationRole.ANALYST
SCHEDULES, RUNS = "/analytics/report-schedules", "/analytics/report-runs"
#: Monday morning after the week that ``analytics_support`` describes.
MONDAY = datetime(2026, 3, 9, 7, tzinfo=UTC)
#: Routes with a resource id, for the matrix in ``test_tenant_isolation.py``;
#: see test_another_organizations_reports_do_not_exist.
BY_ID = [
    ("GET", "/analytics/report-schedules/{schedule_id}", None),
    ("PATCH", "/analytics/report-schedules/{schedule_id}", {"name": "Mine"}),
    ("DELETE", "/analytics/report-schedules/{schedule_id}", None),
    ("GET", "/analytics/report-runs/{run_id}/download", None),
]


class Reports:
    """One organization with a fleet, a manager and an analyst."""

    def __init__(
        self, tenants: TenancyHarness, world: World, manager: Actor, analyst: Actor
    ) -> None:
        self.tenants, self.world = tenants, world
        self.manager, self.analyst = manager, analyst
        self.settings = tenants.settings.model_copy(
            update={"email_provider": "smtp", "report_retry_backoff_seconds": 60.0}
        )

    @property
    def organization_id(self) -> UUID:
        return self.world.organization_id

    async def schedule(self, **values: Any) -> dict[str, Any]:
        body = {
            "name": "Weekly fleet",
            "report": "fleet_utilization",
            "frequency": "weekly",
            "hour": 6,
            "enabled": True,
            "recipient_ids": [str(self.analyst.user_id)],
            **values,
        }
        return await created(await self.manager.post(SCHEDULES, body))

    async def due(self, **values: Any) -> dict[str, Any]:
        """A schedule whose time has come at ``MONDAY``."""
        schedule = await self.schedule(**values)
        await self.change(
            ReportSchedule, ReportSchedule.id == UUID(schedule["id"]), next_run_at=MONDAY
        )
        return schedule

    async def change(self, model: Any, *where: Any, **values: Any) -> None:
        async with self.tenants.factory() as session:
            await session.execute(
                update(model)
                .where(*where)
                .values(**values)
                .execution_options(synchronize_session=False)
            )
            await session.commit()

    def runner(self, worker: str = "w1", now: datetime = MONDAY, **overrides: Any) -> ReportRunner:
        return ReportRunner(
            self.tenants.factory,
            self.settings.model_copy(update=overrides),
            worker_id=worker,
            clock=lambda: now,
        )

    async def work(self, now: datetime = MONDAY, **overrides: Any) -> None:
        runner = self.runner(now=now, **overrides)
        while await runner.run_batch():
            pass

    async def runs(self) -> list[ReportRun]:
        async with self.tenants.factory() as session:
            return list(
                await session.scalars(
                    select(ReportRun)
                    .options(undefer(ReportRun.content))
                    .where(ReportRun.organization_id == self.organization_id)
                    .order_by(ReportRun.first_day, ReportRun.id)
                )
            )

    async def told(self) -> list[Notification]:
        async with self.tenants.factory() as session:
            return list(
                await session.scalars(
                    select(Notification).where(Notification.organization_id == self.organization_id)
                )
            )

    async def emails(self) -> int:
        async with self.tenants.factory() as session:
            return int(
                await session.scalar(
                    select(func.count())
                    .select_from(NotificationDelivery)
                    .where(NotificationDelivery.organization_id == self.organization_id)
                )
                or 0
            )


@pytest_asyncio.fixture
async def reports(tenants: TenancyHarness) -> Reports:
    return await build(tenants)


async def build(tenants: TenancyHarness) -> Reports:
    organization_id = await tenants.organization()
    world = await build_world(organization_id).save(tenants.factory)
    return Reports(
        tenants,
        world,
        await tenants.member(organization_id, MANAGER),
        await tenants.member(organization_id, ANALYST),
    )


# -- configuration -------------------------------------------------------------------


async def test_schedules_and_their_email_are_off_unless_asked_for(reports: Reports) -> None:
    body = {"name": "Daily", "report": "delay_analysis", "frequency": "daily"}
    schedule = await created(await reports.manager.post(SCHEDULES, body))
    assert (schedule["enabled"], schedule["email"]) == (False, False)
    assert (schedule["next_run_at"], schedule["recipient_ids"]) == (None, [])
    await reports.work()
    assert await reports.runs() == []


async def test_switching_on_plans_the_next_run_and_off_forgets_it(reports: Reports) -> None:
    schedule = await reports.schedule(enabled=False)
    path = f"{SCHEDULES}/{schedule['id']}"
    before = datetime.now(UTC)
    on = (await reports.manager.patch(path, {"enabled": True, "hour": 4})).json()
    planned = datetime.fromisoformat(on["next_run_at"])
    assert before < planned <= before + timedelta(days=7, hours=1)
    assert (planned.weekday(), planned.hour, on["recipient_ids"]) == (
        0,
        4,
        schedule["recipient_ids"],
    )
    renamed = (await reports.manager.patch(path, {"name": "New"})).json()
    assert (renamed["name"], renamed["next_run_at"]) == ("New", on["next_run_at"])
    off = (await reports.manager.patch(path, {"enabled": False, "recipient_ids": []})).json()
    assert (off["next_run_at"], off["recipient_ids"]) == (None, [])
    actions = [
        event.details
        for event in await reports.tenants.audit_events(
            reports.organization_id, "report_schedule.update"
        )
    ]
    assert [sorted(details["changed"]) for details in actions] == [
        ["enabled", "hour"],
        ["name"],
        ["enabled", "recipient_ids"],
    ]


async def test_only_members_who_may_read_reports_can_receive_them(
    reports: Reports, tenants: TenancyHarness
) -> None:
    stranger = await tenants.member(await tenants.organization(), OWNER)
    messages = set()
    for user_id in (stranger.user_id, uuid4()):
        body = {
            "name": "X",
            "report": "fleet_utilization",
            "frequency": "daily",
            "recipient_ids": [str(user_id)],
        }
        refused = await reports.manager.post(SCHEDULES, body)
        assert refused.status_code == 422
        messages.add(refused.json()["error"]["message"].replace(str(user_id), "ID"))
        schedule = await reports.schedule(name=str(user_id)[:8])
        changed = await reports.manager.patch(
            f"{SCHEDULES}/{schedule['id']}", {"recipient_ids": [str(user_id)]}
        )
        assert changed.status_code == 422
    assert len(messages) == 1  # it does not tell whether such a user exists


@pytest.mark.parametrize(
    "wrong",
    [
        {"hour": 24},
        {"report": "passwords"},
        {"frequency": "hourly"},
        {"name": "  "},
        {"organization_id": str(uuid4())},
        {"enabled": None},
        {"recipient_ids": [str(uuid4())] * 51},
    ],
)
async def test_invalid_schedules_are_refused(tenants: TenancyHarness, wrong: Any) -> None:
    manager = await tenants.member(await tenants.organization(), MANAGER)
    body = {"name": "X", "report": "fleet_utilization", "frequency": "daily", **wrong}
    assert (await manager.post(SCHEDULES, body)).status_code == 422


async def test_analysts_read_and_download_but_do_not_configure(reports: Reports) -> None:
    schedule = await reports.due()
    await reports.work()
    path = f"{SCHEDULES}/{schedule['id']}"
    assert (await reports.analyst.get(path)).json()["name"] == "Weekly fleet"
    assert (await reports.analyst.get(SCHEDULES)).json()["total"] == 1
    body = {"name": "X", "report": "fleet_utilization", "frequency": "daily"}
    assert (await reports.analyst.post(SCHEDULES, body)).status_code == 403
    assert (await reports.analyst.patch(path, {"enabled": False})).status_code == 403
    assert (await reports.analyst.delete(path)).status_code == 403
    (run,) = (await reports.analyst.get(RUNS)).json()["items"]
    assert (await reports.analyst.get(f"{RUNS}/{run['id']}/download")).status_code == 200


async def test_the_number_of_schedules_is_limited_even_at_the_same_time(
    reports: Reports, tenants: TenancyHarness
) -> None:
    tenants.app.state.settings = tenants.settings.model_copy(
        update={"report_max_schedules_per_organization": 2}
    )
    body = {"name": "X", "report": "fleet_utilization", "frequency": "daily"}
    answers = await asyncio.gather(*(reports.manager.post(SCHEDULES, body) for _ in range(5)))
    assert sorted(answer.status_code for answer in answers) == [201, 201, 409, 409, 409]


async def test_another_organizations_reports_do_not_exist(
    reports: Reports, tenants: TenancyHarness
) -> None:
    theirs = await build(tenants)
    schedule = await theirs.due()
    await theirs.work()
    (run,) = await theirs.runs()
    ids = {"schedule_id": schedule["id"], "run_id": str(run.id)}
    for method, template, body in BY_ID:
        foreign = await reports.manager.request(method, template.format(**ids), json=body)
        unknown = await reports.manager.request(
            method, template.format(**{key: str(uuid4()) for key in ids}), json=body
        )
        assert foreign.status_code == unknown.status_code == 404
        assert foreign.json()["error"]["message"] == unknown.json()["error"]["message"]
    assert (await reports.manager.get(SCHEDULES)).json()["total"] == 0
    assert (await reports.manager.get(RUNS)).json()["total"] == 0
    assert (await reports.manager.get(f"{RUNS}?schedule_id={schedule['id']}")).json()["total"] == 0
    assert (await theirs.manager.get(f"{SCHEDULES}/{schedule['id']}")).json() == {
        **schedule,
        "next_run_at": "2026-03-16T06:00:00Z",
        "updated_at": (await theirs.manager.get(f"{SCHEDULES}/{schedule['id']}")).json()[
            "updated_at"
        ],
    }


# -- execution -----------------------------------------------------------------------


async def test_a_due_report_is_produced_stored_and_announced(reports: Reports) -> None:
    schedule = await reports.due(email=True)
    await reports.work()
    (run,) = await reports.runs()
    assert (run.status, run.attempts, run.row_count) == (ReportRunStatus.SUCCEEDED, 1, 3)
    assert (run.first_day, run.last_day) == (date(2026, 3, 2), date(2026, 3, 8))
    assert run.content is not None
    rows = list(csv.DictReader(io.StringIO(gzip.decompress(run.content).decode(), newline="")))
    assert [(row["vehicle"], row["distance_km"]) for row in rows] == [
        ("V1", "150.0"),
        ("V2", "200.0"),
        ("V3", "0.0"),
    ]

    (notification,) = await reports.told()
    assert notification.user_id == reports.analyst.user_id
    assert (notification.category, notification.severity, notification.event_id) == (
        NotificationCategory.REPORT,
        AlertSeverity.INFO,
        run.id,
    )
    assert notification.subject == {
        "report_schedule_id": schedule["id"],
        "report_run_id": str(run.id),
    }
    assert "Weekly fleet" in notification.title
    for secret in ("V1", "150", "Driver"):
        assert secret not in f"{notification.title}{notification.body}"
    # Nobody gets an e-mail of a report that they did not ask to be mailed.
    assert await reports.emails() == 0

    (item,) = (await reports.analyst.get(f"{RUNS}?schedule_id={schedule['id']}")).json()["items"]
    assert (item["status"], item["row_count"], "content" in item) == ("succeeded", 3, False)
    file = await reports.analyst.get(f"{RUNS}/{item['id']}/download")
    assert file.content == gzip.decompress(run.content)
    assert file.headers["content-disposition"] == (
        'attachment; filename="fleet_utilization_2026-03-02_2026-03-08.csv"'
    )
    assert file.headers["content-type"] == "text/csv; charset=utf-8"
    (event,) = await reports.tenants.audit_events(reports.organization_id, "report.download")
    assert event.actor_user_id == reports.analyst.user_id


@pytest.mark.parametrize(
    ("schedule_email", "preference", "provider", "expected"),
    [
        (True, "info", "smtp", 1),
        (True, "critical", "smtp", 0),
        (False, "info", "smtp", 0),
        (True, "info", "disabled", 0),
    ],
)
async def test_email_needs_the_schedule_the_member_and_a_provider(
    reports: Reports, schedule_email: bool, preference: str, provider: str, expected: int
) -> None:
    choice = {
        "category": "report",
        "in_app": True,
        "email": True,
        "email_min_severity": preference,
    }
    saved = await reports.analyst.put("/notifications/preferences", {"preferences": [choice]})
    assert saved.status_code == 200, saved.text
    await reports.due(email=schedule_email)
    await reports.work(email_provider=provider)
    assert len(await reports.told()) == 1
    assert await reports.emails() == expected


async def test_a_member_who_wants_no_reports_is_not_told(reports: Reports) -> None:
    choice = {"category": "report", "in_app": False, "email": False}
    await reports.analyst.put("/notifications/preferences", {"preferences": [choice]})
    await reports.due()
    await reports.work()
    assert (await reports.runs())[0].status is ReportRunStatus.SUCCEEDED
    assert await reports.told() == []


async def test_a_removed_recipient_is_not_told(reports: Reports) -> None:
    await reports.due(
        recipient_ids=[str(reports.analyst.user_id), str(reports.manager.user_id)], email=True
    )
    await reports.change(
        OrganizationMembership,
        OrganizationMembership.user_id == reports.analyst.user_id,
        status=MembershipStatus.DEACTIVATED,
        deactivated_at=datetime.now(UTC),
    )
    await reports.work()
    assert [row.user_id for row in await reports.told()] == [reports.manager.user_id]


async def test_many_workers_produce_one_report(reports: Reports) -> None:
    for number in range(3):
        await reports.due(name=f"Report {number}")
    workers = [reports.runner(f"w{number}") for number in range(6)]

    async def drain(worker: ReportRunner) -> None:
        while await worker.run_batch():
            pass

    await asyncio.gather(*(drain(worker) for worker in workers))
    await reports.work()
    runs = await reports.runs()
    assert [(run.status, run.attempts) for run in runs] == [(ReportRunStatus.SUCCEEDED, 1)] * 3
    assert len(await reports.told()) == 3


async def test_after_an_outage_only_the_latest_period_is_reported(reports: Reports) -> None:
    schedule = await reports.due()
    await reports.work(now=MONDAY + timedelta(days=23))
    (run,) = await reports.runs()
    assert (run.first_day, run.last_day) == (date(2026, 3, 23), date(2026, 3, 29))
    now = (await reports.manager.get(f"{SCHEDULES}/{schedule['id']}")).json()
    assert now["next_run_at"] == "2026-04-06T06:00:00Z"


async def test_days_are_those_of_the_organization(reports: Reports) -> None:
    owner = await reports.tenants.member(reports.organization_id, OWNER)
    changed = await owner.patch(
        f"/organizations/{reports.organization_id}/settings", {"timezone": "Asia/Tokyo"}
    )
    assert changed.status_code == 200
    await reports.due(frequency="daily", hour=7)
    # 22:30 UTC on Sunday is Monday, 07:30, in Tokyo: Sunday is over there.
    await reports.change(
        ReportSchedule,
        ReportSchedule.organization_id == reports.organization_id,
        next_run_at=datetime(2026, 3, 8, 22, tzinfo=UTC),
    )
    await reports.work(now=datetime(2026, 3, 8, 22, 30, tzinfo=UTC))
    (run,) = await reports.runs()
    assert (run.first_day, run.timezone) == (date(2026, 3, 8), "Asia/Tokyo")


async def test_a_suspended_organization_gets_no_reports(reports: Reports) -> None:
    await reports.due()
    await reports.change(
        Organization,
        Organization.id == reports.organization_id,
        status=OrganizationStatus.SUSPENDED,
    )
    await reports.work()
    assert await reports.runs() == [] and await reports.told() == []


async def test_an_organization_suspended_after_planning_gets_no_report(reports: Reports) -> None:
    await reports.due()
    await reports.runner().plan()
    await reports.change(
        Organization,
        Organization.id == reports.organization_id,
        status=OrganizationStatus.SUSPENDED,
    )
    await reports.work()
    (run,) = await reports.runs()
    assert (run.status, run.last_error) == (ReportRunStatus.FAILED, "organization_inactive")
    assert run.content is None and await reports.told() == []


async def test_who_may_no_longer_read_a_report_is_neither_told_nor_served(
    reports: Reports, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Today every role may read every report; the check must not depend on that."""
    both = [str(reports.analyst.user_id), str(reports.manager.user_id)]
    await reports.due(recipient_ids=both)
    kind = ReportKind.FLEET_UTILIZATION
    needed = EXPORTS[kind].permissions | {Permission.REPORT_MANAGE}  # which analysts lack
    monkeypatch.setitem(EXPORTS, kind, replace(EXPORTS[kind], permissions=needed))
    await reports.work()

    assert [item.user_id for item in await reports.told()] == [reports.manager.user_id]
    (run,) = await reports.runs()
    path = f"{RUNS}/{run.id}/download"
    assert (await reports.analyst.get(path)).status_code == 403
    assert (await reports.manager.get(path)).status_code == 200


async def test_what_was_switched_off_meanwhile_is_not_produced(reports: Reports) -> None:
    schedule = await reports.due()
    runner = reports.runner()
    await runner.plan()
    assert [run.status for run in await reports.runs()] == [ReportRunStatus.PENDING]
    await reports.manager.patch(f"{SCHEDULES}/{schedule['id']}", {"enabled": False})
    await reports.work()
    (run,) = await reports.runs()
    assert (run.status, run.last_error) == (ReportRunStatus.FAILED, "schedule_disabled")
    assert await reports.told() == []


async def test_deleting_a_schedule_deletes_its_files(reports: Reports) -> None:
    schedule = await reports.due()
    await reports.work()
    assert (await reports.manager.delete(f"{SCHEDULES}/{schedule['id']}")).status_code == 204
    assert await reports.runs() == []
    assert (await reports.manager.get(SCHEDULES)).json()["total"] == 0


# -- failures ------------------------------------------------------------------------


async def test_a_too_long_report_fails_once_and_says_so(reports: Reports) -> None:
    await reports.due()
    await reports.work(analytics_export_max_rows=2)
    (run,) = await reports.runs()
    assert (run.status, run.attempts, run.last_error) == (
        ReportRunStatus.FAILED,
        1,
        "too_many_rows",
    )
    (notification,) = await reports.told()
    assert notification.severity is AlertSeverity.WARNING
    assert (await reports.analyst.get(f"{RUNS}/{run.id}/download")).status_code == 409


async def test_errors_are_retried_with_growing_pauses_then_given_up(
    reports: Reports, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def broken(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("postgresql://secret@host")

    monkeypatch.setattr(reports_module, "export_report", broken)
    await reports.due()
    now, pauses = MONDAY, []
    for _ in range(3):
        await reports.work(now=now, report_max_attempts=3)
        (run,) = await reports.runs()
        assert run.last_error == "internal_error"
        if run.status is ReportRunStatus.PENDING:
            pauses.append((run.next_attempt_at - now).total_seconds())
            assert await reports.told() == []
            now = run.next_attempt_at
    assert pauses == [60, 120]
    assert (run.status, run.attempts) == (ReportRunStatus.FAILED, 3)
    assert len(await reports.told()) == 1


async def test_a_lost_lease_is_taken_over_and_the_late_result_discarded(
    reports: Reports, monkeypatch: pytest.MonkeyPatch
) -> None:
    await reports.due()
    entered, resume = asyncio.Event(), asyncio.Event()

    async def slow(*args: Any, **kwargs: Any) -> Any:
        file = await export_report(*args, **kwargs)
        if not entered.is_set():
            entered.set()
            await resume.wait()
        return file

    monkeypatch.setattr(reports_module, "export_report", slow)
    stuck = asyncio.create_task(reports.runner("stuck").run_batch())
    await asyncio.wait_for(entered.wait(), 30)
    # Not yet: its lease still holds.
    await reports.runner("other", now=MONDAY + timedelta(seconds=299)).run_batch()
    assert (await reports.runs())[0].attempts == 1
    await reports.runner("other", now=MONDAY + timedelta(seconds=301)).run_batch()
    resume.set()
    await stuck
    (run,) = await reports.runs()
    assert (run.status, run.attempts) == (ReportRunStatus.SUCCEEDED, 2)
    assert len(await reports.told()) == 1


async def test_a_run_that_kills_its_worker_is_given_up(reports: Reports) -> None:
    await reports.due()
    await reports.runner().plan()
    await reports.change(
        ReportRun,
        ReportRun.organization_id == reports.organization_id,
        status=ReportRunStatus.RUNNING,
        attempts=5,
        locked_by="gone",
        lease_expires_at=MONDAY - timedelta(seconds=1),
    )
    await reports.work()
    (run,) = await reports.runs()
    assert (run.status, run.last_error) == (ReportRunStatus.FAILED, "worker_lost")


async def test_old_runs_are_deleted_after_the_retention_time(reports: Reports) -> None:
    await reports.due()
    await reports.work()
    await reports.runner(now=MONDAY + timedelta(days=89)).purge()
    assert len(await reports.runs()) == 1
    await reports.runner(now=MONDAY + timedelta(days=91)).purge()
    assert await reports.runs() == []


async def test_the_worker_runs_reports_and_reports_their_age(reports: Reports) -> None:
    from app.observability.metrics import REPORT_OLDEST_SECONDS
    from app.services.notifications.monitoring import publish_queue_metrics
    from app.workers.notification_worker import NotificationWorker

    schedule = await reports.schedule(frequency="daily")
    await reports.change(
        ReportSchedule,
        ReportSchedule.id == UUID(schedule["id"]),
        next_run_at=datetime.now(UTC) - timedelta(minutes=30),
    )
    await publish_queue_metrics(reports.tenants.factory, reports.settings)
    assert 1700 < REPORT_OLDEST_SECONDS._value.get() < 2000
    worker = NotificationWorker(
        reports.tenants.factory,
        reports.settings,
        None,
        worker_id="test",
        stop_event=asyncio.Event(),
    )
    await worker.run_once()
    assert [run.status for run in await reports.runs()] == [ReportRunStatus.SUCCEEDED]
    await publish_queue_metrics(reports.tenants.factory, reports.settings)
    assert REPORT_OLDEST_SECONDS._value.get() == 0


async def test_one_broken_organization_does_not_stop_the_others(
    reports: Reports, tenants: TenancyHarness
) -> None:
    broken = await build(tenants)
    await broken.due()
    await broken.change(
        Organization,
        Organization.id == broken.organization_id,
        settings={"timezone": "Mars/Olympus"},
    )
    await reports.due()
    await reports.work()
    assert [run.status for run in await reports.runs()] == [ReportRunStatus.SUCCEEDED]
    assert await broken.runs() == []
