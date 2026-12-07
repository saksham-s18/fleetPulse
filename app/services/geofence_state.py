"""Pure state machine that turns observations into geofence transitions.

No I/O: the evaluator loads a :class:`ZoneSnapshot`, calls :func:`advance` with
one observation and persists the result. Keeping the decision logic here makes
every edge case (duplicates, out-of-order events, dwell, flapping) directly
testable.

Rules
-----
- A vehicle that has never been seen for a geofence starts as ``OUTSIDE`` at the
  beginning of time. A first observation *inside* therefore counts as an
  **enter** (after the dwell time); a first observation outside raises nothing.
- Only observations strictly newer than the last applied ``(recorded_at,
  event_id)`` are applied. Redeliveries (equal pair) and late events (older
  pair) are skipped without any effect, so replaying a stream is idempotent.
- With a dwell time ``D`` the vehicle must be observed on the other side of the
  boundary continuously for ``D`` seconds, measured on event timestamps, before
  the transition is confirmed. An observation back on the confirmed side
  cancels the pending transition.
"""

from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from uuid import UUID

from app.models.enums import AlertType, ZoneState

#: Placeholder "last event" of a vehicle that has no state yet: older than any real GPS
#: observation. (Year 1 would be the natural choice, but asyncpg decodes it as a *naive*
#: datetime, which breaks comparisons; 1900 round-trips as timezone-aware.)
EPOCH = datetime(1900, 1, 1, tzinfo=UTC)
NIL_EVENT_ID = UUID(int=0)


class SkipReason(StrEnum):
    DUPLICATE = "duplicate"
    OUT_OF_ORDER = "out_of_order"


@dataclass(frozen=True, slots=True)
class ZoneSnapshot:
    """Persisted state of one (geofence, vehicle) pair."""

    zone_state: ZoneState
    pending_state: ZoneState | None
    pending_since: datetime | None
    last_recorded_at: datetime
    last_event_id: UUID
    state_changed_at: datetime | None

    @classmethod
    def initial(cls) -> "ZoneSnapshot":
        return cls(ZoneState.OUTSIDE, None, None, EPOCH, NIL_EVENT_ID, None)


@dataclass(frozen=True, slots=True)
class Transition:
    """A confirmed enter or exit."""

    alert_type: AlertType
    #: When the vehicle was first observed on the new side (start of the dwell).
    first_seen_at: datetime


@dataclass(frozen=True, slots=True)
class Advance:
    """Result of applying one observation."""

    snapshot: ZoneSnapshot
    transition: Transition | None = None
    skipped: SkipReason | None = None


def advance(
    snapshot: ZoneSnapshot,
    *,
    inside: bool,
    recorded_at: datetime,
    event_id: UUID,
    dwell_seconds: int,
) -> Advance:
    """Apply one observation to ``snapshot``."""
    incoming = (recorded_at, event_id)
    last = (snapshot.last_recorded_at, snapshot.last_event_id)
    if incoming == last:
        return Advance(snapshot, skipped=SkipReason.DUPLICATE)
    if incoming < last:
        return Advance(snapshot, skipped=SkipReason.OUT_OF_ORDER)

    observed = ZoneState.INSIDE if inside else ZoneState.OUTSIDE
    zone_state = snapshot.zone_state
    pending_state: ZoneState | None = None
    pending_since: datetime | None = None
    state_changed_at = snapshot.state_changed_at
    transition: Transition | None = None

    if observed is not zone_state:
        pending_state = observed
        pending_since = (
            snapshot.pending_since
            if snapshot.pending_state is observed and snapshot.pending_since is not None
            else recorded_at
        )
        if (recorded_at - pending_since).total_seconds() >= dwell_seconds:
            transition = Transition(
                AlertType.GEOFENCE_ENTER if inside else AlertType.GEOFENCE_EXIT, pending_since
            )
            zone_state = observed
            state_changed_at = recorded_at
            pending_state, pending_since = None, None

    return Advance(
        ZoneSnapshot(
            zone_state=zone_state,
            pending_state=pending_state,
            pending_since=pending_since,
            last_recorded_at=recorded_at,
            last_event_id=event_id,
            state_changed_at=state_changed_at,
        ),
        transition,
    )
