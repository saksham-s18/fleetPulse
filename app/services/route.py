"""Route plans: create, revise and assign to shipments.

A route's plan is immutable per revision (see :mod:`app.models.route`).
Planning uses only built-in, deterministic providers - no external or paid
routing API: the straight-line provider for stops alone, or a client-supplied
path validated against the stops.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import BadRequestError, ConflictError, NotFoundError
from app.models.enums import ShipmentStatus
from app.models.route import Route, RouteRevision, ShipmentRouteAssignment
from app.repositories.shipment import ShipmentRepository
from app.schemas.common import Page
from app.schemas.route import (
    RouteCreate,
    RoutePlan,
    RouteRead,
    RouteRevisionRead,
    RouteUpdate,
    ShipmentRouteAssign,
    ShipmentRouteRead,
)
from app.services.audit import AuditAction, AuditService
from app.services.geometry import GeometryError
from app.services.intelligence.route_provider import (
    PlannedRoute,
    StraightLineRouteProvider,
    plan_from_geometry,
)
from app.services.pagination import build_page
from app.services.transactions import commit_session

_CLOSED_SHIPMENTS = (ShipmentStatus.DELIVERED, ShipmentStatus.CANCELLED)


class RouteService:
    def __init__(self, session: AsyncSession, *, planning_speed_kmph: float) -> None:
        self._session = session
        self._planning_speed = planning_speed_kmph
        self._audit = AuditService(session)

    # -- planning -----------------------------------------------------------
    async def _plan(self, plan: RoutePlan) -> PlannedRoute:
        stops = [(stop.latitude, stop.longitude) for stop in plan.stops]
        try:
            if plan.geometry is None:
                return await StraightLineRouteProvider(
                    planning_speed_kmph=self._planning_speed
                ).plan(stops)
            return plan_from_geometry(
                stops,
                [(point[0], point[1]) for point in plan.geometry],
                planning_speed_kmph=self._planning_speed,
            )
        except (GeometryError, ValueError) as exc:
            raise BadRequestError(f"Invalid route plan: {exc}") from exc

    def _revision(
        self, route_id: UUID, number: int, plan: RoutePlan, planned: PlannedRoute
    ) -> RouteRevision:
        return RouteRevision(
            id=uuid4(),
            route_id=route_id,
            revision=number,
            stops=[stop.model_dump() for stop in plan.stops],
            geometry=None
            if plan.geometry is None
            else [[point[0], point[1]] for point in plan.geometry],
            distance_m=planned.distance_m,
            duration_s=planned.duration_s,
            provider=planned.provider,
        )

    # -- routes -------------------------------------------------------------
    async def create(self, data: RouteCreate, *, route_id: UUID | None = None) -> RouteRead:
        planned = await self._plan(data)
        route = Route(
            id=route_id or uuid4(),
            name=data.name,
            description=data.description,
            is_active=True,
            current_revision=1,
        )
        self._session.add(route)
        await self._session.flush()
        revision = self._revision(route.id, 1, data, planned)
        self._session.add(revision)
        self._audit.record(
            AuditAction.ROUTE_CREATE,
            resource_type="route",
            resource_id=route.id,
            details={
                "name": route.name,
                "stops": len(data.stops),
                "provider": planned.provider,
                "distance_m": round(planned.distance_m),
            },
        )
        await commit_session(self._session)
        return await self.get(route.id)

    async def list(self, *, page: int, page_size: int, is_active: bool | None) -> Page[RouteRead]:
        statement = select(Route)
        count = select(func.count()).select_from(Route)
        if is_active is not None:
            statement = statement.where(Route.is_active == is_active)
            count = count.where(Route.is_active == is_active)
        total = (await self._session.execute(count)).scalar_one()
        routes = (
            await self._session.execute(
                statement.order_by(Route.created_at.desc(), Route.id)
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).scalars()
        items = [RouteRead.model_validate(route) for route in routes]
        return build_page(items, total, page, page_size)

    async def get(self, route_id: UUID) -> RouteRead:
        route = await self._route(route_id)
        read = RouteRead.model_validate(route)
        current = await self._revision_row(route.id, route.current_revision)
        read.current = None if current is None else RouteRevisionRead.model_validate(current)
        return read

    async def update(self, route_id: UUID, data: RouteUpdate) -> RouteRead:
        changes: dict[str, Any] = data.model_dump(exclude_unset=True)
        if not changes:
            raise BadRequestError("No fields were provided for update.")
        if "name" in changes and (changes["name"] is None or not changes["name"].strip()):
            raise BadRequestError("'name' cannot be blank.")
        if "is_active" in changes and changes["is_active"] is None:
            raise BadRequestError("'is_active' cannot be null.")
        route = await self._route(route_id, for_update=True)
        for field, value in changes.items():
            setattr(route, field, value.strip() if field == "name" else value)
        self._audit.record(
            AuditAction.ROUTE_UPDATE,
            resource_type="route",
            resource_id=route.id,
            details={"fields": sorted(changes)},
        )
        await commit_session(self._session)
        return await self.get(route_id)

    async def add_revision(self, route_id: UUID, plan: RoutePlan) -> RouteRevisionRead:
        route = await self._route(route_id, for_update=True)  # serialises revision numbers
        planned = await self._plan(plan)
        number = route.current_revision + 1
        revision = self._revision(route.id, number, plan, planned)
        self._session.add(revision)
        route.current_revision = number
        route.updated_at = datetime.now(UTC)
        self._audit.record(
            AuditAction.ROUTE_REVISE,
            resource_type="route",
            resource_id=route.id,
            details={"revision": number, "provider": planned.provider},
        )
        await commit_session(self._session)
        await self._session.refresh(revision)
        return RouteRevisionRead.model_validate(revision)

    async def get_revision(self, route_id: UUID, number: int) -> RouteRevisionRead:
        await self._route(route_id)
        revision = await self._revision_row(route_id, number)
        if revision is None:
            raise NotFoundError("Route revision not found.")
        return RouteRevisionRead.model_validate(revision)

    # -- shipments ----------------------------------------------------------
    async def assign(self, shipment_id: UUID, data: ShipmentRouteAssign) -> ShipmentRouteRead:
        shipment = await ShipmentRepository(self._session).get_for_update(shipment_id)
        if shipment is None:
            raise NotFoundError("Shipment not found.")
        if shipment.status in _CLOSED_SHIPMENTS:
            raise ConflictError(f"A {shipment.status.value} shipment cannot change its route.")
        route = await self._route(data.route_id)
        if not route.is_active:
            raise ConflictError("The route is inactive.")
        number = data.revision or route.current_revision
        revision = await self._revision_row(route.id, number)
        if revision is None:
            raise NotFoundError("Route revision not found.")

        active = await self._active_assignment(shipment_id)
        if active is not None and active.route_revision_id == revision.id:
            return await self._read_assignment(active)  # already assigned: no-op
        now = datetime.now(UTC)
        if active is not None:
            active.ended_at = max(now, active.assigned_at)
            await self._session.flush()  # free the one-active-per-shipment slot
        assignment = ShipmentRouteAssignment(
            id=uuid4(),
            shipment_id=shipment_id,
            route_revision_id=revision.id,
            assigned_at=now,
        )
        self._session.add(assignment)
        self._audit.record(
            AuditAction.SHIPMENT_ROUTE_ASSIGN,
            resource_type="shipment",
            resource_id=shipment_id,
            details={
                "route_id": str(route.id),
                "revision": number,
                "replaced": None if active is None else str(active.route_revision_id),
            },
        )
        await commit_session(self._session)
        return await self._read_assignment(assignment)

    async def unassign(self, shipment_id: UUID) -> None:
        shipment = await ShipmentRepository(self._session).get_for_update(shipment_id)
        if shipment is None:
            raise NotFoundError("Shipment not found.")
        active = await self._active_assignment(shipment_id)
        if active is None:
            raise NotFoundError("The shipment has no route.")
        active.ended_at = max(datetime.now(UTC), active.assigned_at)
        self._audit.record(
            AuditAction.SHIPMENT_ROUTE_UNASSIGN,
            resource_type="shipment",
            resource_id=shipment_id,
            details={"route_revision_id": str(active.route_revision_id)},
        )
        await commit_session(self._session)

    async def current_for_shipment(self, shipment_id: UUID) -> ShipmentRouteRead:
        await self._require_shipment(shipment_id)
        active = await self._active_assignment(shipment_id)
        if active is None:
            raise NotFoundError("The shipment has no route.")
        return await self._read_assignment(active)

    async def history_for_shipment(
        self, shipment_id: UUID, *, page: int, page_size: int
    ) -> Page[ShipmentRouteRead]:
        await self._require_shipment(shipment_id)
        condition = ShipmentRouteAssignment.shipment_id == shipment_id
        total = (
            await self._session.execute(
                select(func.count()).select_from(ShipmentRouteAssignment).where(condition)
            )
        ).scalar_one()
        rows = (
            await self._session.execute(
                select(ShipmentRouteAssignment)
                .where(condition)
                .order_by(ShipmentRouteAssignment.assigned_at.desc(), ShipmentRouteAssignment.id)
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).scalars()
        items = [await self._read_assignment(row) for row in rows]
        return build_page(items, total, page, page_size)

    # -- helpers ------------------------------------------------------------
    async def _route(self, route_id: UUID, *, for_update: bool = False) -> Route:
        # populate_existing: server-generated columns (created_at, updated_at) of
        # rows written in this session are reloaded, not left unloaded.
        statement = (
            select(Route).where(Route.id == route_id).execution_options(populate_existing=True)
        )
        if for_update:
            statement = statement.with_for_update()
        route = (await self._session.execute(statement)).scalar_one_or_none()
        if route is None:
            raise NotFoundError("Route not found.")
        return route

    async def _revision_row(self, route_id: UUID, number: int) -> RouteRevision | None:
        return (
            await self._session.execute(
                select(RouteRevision)
                .where(RouteRevision.route_id == route_id, RouteRevision.revision == number)
                .execution_options(populate_existing=True)
            )
        ).scalar_one_or_none()

    async def _active_assignment(self, shipment_id: UUID) -> ShipmentRouteAssignment | None:
        return (
            await self._session.execute(
                select(ShipmentRouteAssignment).where(
                    ShipmentRouteAssignment.shipment_id == shipment_id,
                    ShipmentRouteAssignment.ended_at.is_(None),
                )
            )
        ).scalar_one_or_none()

    async def _require_shipment(self, shipment_id: UUID) -> None:
        if await ShipmentRepository(self._session).get(shipment_id) is None:
            raise NotFoundError("Shipment not found.")

    async def _read_assignment(self, assignment: ShipmentRouteAssignment) -> ShipmentRouteRead:
        revision, route = (
            await self._session.execute(
                select(RouteRevision, Route)
                .join(Route, Route.id == RouteRevision.route_id)
                .where(RouteRevision.id == assignment.route_revision_id)
            )
        ).one()
        return ShipmentRouteRead(
            id=assignment.id,
            shipment_id=assignment.shipment_id,
            route_id=route.id,
            route_name=route.name,
            revision=revision.revision,
            route_revision_id=revision.id,
            distance_m=revision.distance_m,
            duration_s=revision.duration_s,
            assigned_at=assignment.assigned_at,
            ended_at=assignment.ended_at,
        )
