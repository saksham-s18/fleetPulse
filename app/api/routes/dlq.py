"""Dead-letter inspection and controlled replay endpoints.

Inspection never consumes Kafka: every read is served from the durable
PostgreSQL registry. Payload content is available only through the dedicated
endpoint guarded by ``dlq:inspect_payload``. Replay records intent; the
standalone ``dlq_replay_worker`` performs publication under a lease.
"""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Body, Depends, Header, Query, Response, status
from pydantic import AwareDatetime

from app.api.dependencies import DlqInspectionServiceDep, DlqReplayServiceDep
from app.api.security import platform_scope, require_permission
from app.models.enums import (
    DlqFailureCategory,
    DlqMessageStatus,
    DlqReplayStatus,
)
from app.schemas.dlq import (
    CursorPage,
    DlqDiscardRequest,
    DlqMessageDetail,
    DlqMessageQuery,
    DlqMessageSummary,
    DlqPayloadRead,
    DlqReplayCreate,
    DlqReplayPlan,
    DlqReplayQuery,
    DlqReplayRead,
    DlqReplaySummary,
    DlqStatsRead,
    DlqTopicRead,
)
from app.schemas.errors import ErrorResponse
from app.security.permissions import Permission

router = APIRouter(prefix="/dlq", tags=["dlq"], dependencies=[Depends(platform_scope)])

_READ = [Depends(require_permission(Permission.DLQ_READ))]
_INSPECT = [Depends(require_permission(Permission.DLQ_INSPECT_PAYLOAD))]
_REPLAY = [Depends(require_permission(Permission.DLQ_REPLAY))]
_MANAGE = [Depends(require_permission(Permission.DLQ_MANAGE))]

_NOT_FOUND: dict[int | str, dict[str, object]] = {
    404: {"model": ErrorResponse, "description": "The DLQ record does not exist."},
}
_CONFLICT: dict[int | str, dict[str, object]] = {
    409: {"model": ErrorResponse, "description": "The requested operation conflicts."},
}


@router.get(
    "/topics",
    response_model=list[DlqTopicRead],
    summary="List DLQ topics present in the durable registry",
    dependencies=_READ,
)
async def list_dlq_topics(service: DlqInspectionServiceDep) -> list[DlqTopicRead]:
    return await service.list_topics()


@router.get(
    "/messages",
    response_model=CursorPage[DlqMessageSummary],
    summary="List registered dead-letter messages, newest first",
    dependencies=_READ,
    description=(
        "Metadata only. Pagination is an opaque keyset cursor over "
        "(quarantined_at, id); no payload or original key is returned."
    ),
)
async def list_dlq_messages(
    service: DlqInspectionServiceDep,
    consumer: Annotated[str | None, Query(max_length=32)] = None,
    topic: Annotated[str | None, Query(max_length=249)] = None,
    group: Annotated[str | None, Query(max_length=249)] = None,
    event_id: UUID | None = None,
    failure_category: DlqFailureCategory | None = None,
    message_status: Annotated[DlqMessageStatus | None, Query(alias="status")] = None,
    quarantined_from: Annotated[
        AwareDatetime | None,
        Query(description="Inclusive lower bound on quarantine time (with offset)."),
    ] = None,
    quarantined_to: Annotated[
        AwareDatetime | None,
        Query(description="Inclusive upper bound on quarantine time (with offset)."),
    ] = None,
    cursor: Annotated[str | None, Query(max_length=512)] = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
) -> CursorPage[DlqMessageSummary]:
    query = DlqMessageQuery(
        consumer=consumer,
        topic=topic,
        group=group,
        event_id=event_id,
        failure_category=failure_category,
        status=message_status,
        quarantined_from=quarantined_from,
        quarantined_to=quarantined_to,
        cursor=cursor,
        limit=limit,
    )
    return await service.list_messages(query)


@router.get(
    "/messages/{message_id}",
    response_model=DlqMessageDetail,
    summary="Get one registered message and its replay history",
    responses=_NOT_FOUND,
    dependencies=_READ,
)
async def get_dlq_message(message_id: UUID, service: DlqInspectionServiceDep) -> DlqMessageDetail:
    return await service.get_message(message_id)


@router.get(
    "/messages/{message_id}/payload",
    response_model=DlqPayloadRead,
    summary="Read the original payload (explicitly authorized)",
    responses={
        **_NOT_FOUND,
        409: {
            "model": ErrorResponse,
            "description": "The payload was purged and is no longer in Kafka.",
        },
    },
    dependencies=_INSPECT,
    description=(
        "Returns the unmodified original bytes (UTF-8 text, or base64 when the "
        "payload is not valid UTF-8). The access is audited; the payload itself "
        "is never written to logs or metrics."
    ),
)
async def read_dlq_payload(message_id: UUID, service: DlqInspectionServiceDep) -> DlqPayloadRead:
    return await service.read_payload(message_id)


@router.post(
    "/messages/{message_id}/replay",
    response_model=DlqReplayRead | DlqReplayPlan,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Plan or request a controlled re-publication",
    responses={
        **_NOT_FOUND,
        **_CONFLICT,
        400: {"model": ErrorResponse, "description": "Missing or conflicting idempotency key."},
        422: {"model": ErrorResponse, "description": "Explicit confirmation is required."},
    },
    dependencies=_REPLAY,
    description=(
        "`dry_run=true` validates and returns a plan with HTTP 200. A real "
        "request requires `confirm=true` and an idempotency key (header or "
        "body), returns HTTP 202, and is executed by the replay worker. The "
        "original payload and event id are preserved; the key is `vehicle_id`."
    ),
)
async def replay_dlq_message(
    message_id: UUID,
    payload: DlqReplayCreate,
    response: Response,
    service: DlqReplayServiceDep,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
) -> DlqReplayRead | DlqReplayPlan:
    result = await service.create(message_id, payload, header_idempotency_key=idempotency_key)
    response.status_code = (
        status.HTTP_200_OK if isinstance(result, DlqReplayPlan) else status.HTTP_202_ACCEPTED
    )
    return result


@router.post(
    "/messages/{message_id}/discard",
    response_model=DlqMessageDetail,
    summary="Discard a message without replaying it",
    responses={**_NOT_FOUND, **_CONFLICT},
    dependencies=_MANAGE,
)
async def discard_dlq_message(
    message_id: UUID,
    payload: Annotated[DlqDiscardRequest, Body()],
    service: DlqInspectionServiceDep,
) -> DlqMessageDetail:
    from app.security.context import current_actor_user_id

    return await service.discard(
        message_id,
        reason=payload.reason,
        actor_user_id=current_actor_user_id(),
    )


@router.get(
    "/replays",
    response_model=CursorPage[DlqReplaySummary],
    summary="List replay attempts, newest first",
    dependencies=_READ,
)
async def list_dlq_replays(
    service: DlqReplayServiceDep,
    message_id: UUID | None = None,
    replay_status: Annotated[DlqReplayStatus | None, Query(alias="status")] = None,
    cursor: Annotated[str | None, Query(max_length=512)] = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
) -> CursorPage[DlqReplaySummary]:
    query = DlqReplayQuery(
        message_id=message_id,
        status=replay_status,
        cursor=cursor,
        limit=limit,
    )
    return await service.list(query)


@router.get(
    "/replays/{replay_id}",
    response_model=DlqReplayRead,
    summary="Get one replay with its message metadata",
    responses=_NOT_FOUND,
    dependencies=_READ,
)
async def get_dlq_replay(replay_id: UUID, service: DlqReplayServiceDep) -> DlqReplayRead:
    return await service.get(replay_id)


@router.post(
    "/replays/{replay_id}/cancel",
    response_model=DlqReplayRead,
    summary="Cancel a replay before its publication is acknowledged",
    responses={**_NOT_FOUND, **_CONFLICT},
    dependencies=_REPLAY,
    description=(
        "A queued replay is cancelled immediately. A publication already in "
        "flight is flagged and the worker cancels it if the broker has not "
        "accepted the record yet. Published/completed replays cannot be "
        "cancelled."
    ),
)
async def cancel_dlq_replay(replay_id: UUID, service: DlqReplayServiceDep) -> DlqReplayRead:
    return await service.cancel(replay_id)


@router.get(
    "/stats",
    response_model=DlqStatsRead,
    summary="Registry and replay backlog statistics",
    dependencies=_READ,
)
async def dlq_stats(service: DlqInspectionServiceDep) -> DlqStatsRead:
    return await service.stats()
