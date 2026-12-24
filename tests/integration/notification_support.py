"""Helpers for notification tests: record events, run the pipeline, look at it."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import select, update

from app.infrastructure.email import OutgoingEmail
from app.models import IntelligenceEvent, Notification, NotificationDelivery
from app.models.enums import DelayStatus
from app.security.permissions import OrganizationRole
from app.services.intelligence.events import (
    DelayChanged,
    DeviceSuspicious,
    EventPayload,
    EventType,
    Position,
    RouteDeviation,
    record_event,
)
from app.services.notifications.delivery import DeliveryRunner
from app.services.notifications.dispatcher import DispatchResult, NotificationDispatcher
from tests.integration.tenancy_support import (
    Actor,
    TenancyHarness,
    created,
    shipment_body,
    vehicle_body,
)


class Mailbox:
    """An e-mail provider that keeps messages; ``failures`` are raised first."""

    name = "test"

    def __init__(self, *failures: Exception) -> None:
        self.failures = list(failures)
        self.sent: list[OutgoingEmail] = []
        self.before_send: Callable[[OutgoingEmail], Awaitable[None]] | None = None

    async def send(self, message: OutgoingEmail) -> None:
        if self.before_send is not None:
            await self.before_send(message)
        if self.failures:
            raise self.failures.pop(0)
        self.sent.append(message)

    def to(self, actor: Actor) -> list[OutgoingEmail]:
        return [message for message in self.sent if message.to == actor.email]


@dataclass
class Fleet:
    """One organization with a member of every role, a vehicle and a shipment."""

    tenants: TenancyHarness
    organization_id: UUID
    members: dict[OrganizationRole, Actor]
    vehicle: dict[str, Any]
    shipment: dict[str, Any]
    settings: Any = None
    mailbox: Mailbox = field(default_factory=Mailbox)

    def __post_init__(self) -> None:
        self.settings = self.tenants.settings.model_copy(
            update={
                "email_provider": "smtp",
                "email_retry_backoff_seconds": 0.001,
                "email_retry_backoff_max_seconds": 0.001,
            }
        )

    @property
    def vehicle_id(self) -> UUID:
        return UUID(self.vehicle["id"])

    @property
    def shipment_id(self) -> UUID:
        return UUID(self.shipment["id"])

    def __getitem__(self, role: OrganizationRole) -> Actor:
        return self.members[role]

    async def record(
        self,
        event_type: EventType,
        payload: EventPayload,
        *,
        occurred_at: datetime | None = None,
        key: str | None = None,
        vehicle_id: UUID | None = None,
        shipment_id: UUID | None = None,
        driver_id: UUID | None = None,
    ) -> UUID:
        """Write one event exactly as the application does."""
        key = key or f"test:{uuid4()}"
        async with self.tenants.factory() as session:
            await record_event(
                session,
                event_type=event_type,
                dedupe_key=key,
                occurred_at=occurred_at or datetime.now(UTC),
                payload=payload,
                vehicle_id=vehicle_id,
                shipment_id=shipment_id,
                driver_id=driver_id,
                correlation_id="test-correlation",
            )
            await session.commit()
            found = await session.scalar(
                select(IntelligenceEvent.id).where(IntelligenceEvent.dedupe_key == key)
            )
            assert found is not None
            return found

    async def delay(
        self,
        status: DelayStatus = DelayStatus.DELAYED,
        previous: DelayStatus = DelayStatus.ON_TIME,
        *,
        ago: float = 0,
        **kwargs: Any,
    ) -> UUID:
        now = datetime.now(UTC) - timedelta(seconds=ago)
        kind = {
            DelayStatus.DELAYED: EventType.DELAYED,
            DelayStatus.SEVERELY_DELAYED: EventType.SEVERELY_DELAYED,
        }.get(status, EventType.DELAY_RECOVERED)
        return await self.record(
            kind,
            DelayChanged(
                status=status,
                previous_status=previous,
                deadline=now + timedelta(minutes=30),
                eta=now + timedelta(minutes=72),
                delay_seconds=2520,
                reasons=[],
            ),
            occurred_at=now,
            shipment_id=self.shipment_id,
            vehicle_id=self.vehicle_id,
            **kwargs,
        )

    async def deviation(self, *, ago: float = 0) -> UUID:
        return await self.record(
            EventType.ROUTE_DEVIATION,
            RouteDeviation(
                route_revision_id=None,
                route_kind="planned",
                deviation_meters=812,
                threshold_meters=500,
                position=Position(latitude=52.123456, longitude=13.654321),
            ),
            occurred_at=datetime.now(UTC) - timedelta(seconds=ago),
            vehicle_id=self.vehicle_id,
        )

    async def suspicious(self) -> UUID:
        return await self.record(
            EventType.DEVICE_SUSPICIOUS,
            DeviceSuspicious(
                device_id=None, credential_id=uuid4(), failures=9, reasons={"revoked": 9}
            ),
            vehicle_id=self.vehicle_id,
        )

    async def dispatch(self, **overrides: Any) -> DispatchResult:
        dispatcher = NotificationDispatcher(
            self.tenants.factory, self.settings.model_copy(update=overrides)
        )
        total = DispatchResult()
        while True:
            result = await dispatcher.run_batch()
            total.events += result.events
            total.notifications += result.notifications
            total.deliveries += result.deliveries
            total.outcomes.update(result.outcomes)
            if not result.events:
                return total

    def runner(self, worker: str = "worker-1", **overrides: Any) -> DeliveryRunner:
        return DeliveryRunner(
            self.tenants.factory,
            self.settings.model_copy(update=overrides),
            self.mailbox,
            worker_id=worker,
        )

    async def deliver(self, **overrides: Any) -> None:
        runner = self.runner(**overrides)
        while await runner.run_batch():
            pass

    async def notifications(self, *actors: Actor) -> list[Notification]:
        async with self.tenants.factory() as session:
            statement = select(Notification).where(
                Notification.organization_id == self.organization_id
            )
            if actors:
                statement = statement.where(Notification.user_id.in_([a.user_id for a in actors]))
            return list(await session.scalars(statement.order_by(Notification.occurred_at)))

    async def told(self) -> set[OrganizationRole]:
        """The roles that have a notification of this organization."""
        users = {row.user_id for row in await self.notifications()}
        return {role for role, actor in self.members.items() if actor.user_id in users}

    async def deliveries(self) -> list[NotificationDelivery]:
        async with self.tenants.factory() as session:
            return list(
                await session.scalars(
                    select(NotificationDelivery)
                    .where(NotificationDelivery.organization_id == self.organization_id)
                    .order_by(NotificationDelivery.created_at)
                )
            )

    async def event(self, event_id: UUID) -> IntelligenceEvent:
        async with self.tenants.factory() as session:
            found = await session.get(IntelligenceEvent, event_id)
            assert found is not None
            return found

    async def change(self, model: Any, *where: Any, **values: Any) -> None:
        async with self.tenants.factory() as session:
            await session.execute(
                update(model)
                .where(*where)
                .values(**values)
                .execution_options(synchronize_session=False)
            )
            await session.commit()

    async def prefer(self, role: OrganizationRole, category: str, **choice: Any) -> None:
        body = {"category": category, "email": False, **choice}
        response = await self[role].put("/notifications/preferences", {"preferences": [body]})
        assert response.status_code == 200, response.text


async def build_fleet(
    tenants: TenancyHarness, roles: Sequence[OrganizationRole] = tuple(OrganizationRole)
) -> Fleet:
    organization_id = await tenants.organization("Fleet")
    members = {role: await tenants.member(organization_id, role) for role in roles}
    writer = members[OrganizationRole.OWNER]
    return Fleet(
        tenants,
        organization_id,
        members,
        await created(await writer.post("/vehicles", vehicle_body())),
        await created(await writer.post("/shipments", shipment_body())),
    )
