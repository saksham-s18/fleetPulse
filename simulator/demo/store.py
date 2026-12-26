"""What the traffic needs to go on without a password: device tokens and places.

One file per organization in a folder that only the demo containers can see. A device
token may only report positions of its own vehicle.
"""

from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass, field
from pathlib import Path
from uuid import UUID


@dataclass(slots=True)
class DemoTracker:
    vehicle_id: str
    token: str
    #: The route it drives; ``None`` is parked at the depot.
    route: str | None = None
    #: Along the way there and back.
    distance_km: float = 0.0
    shipment_id: str | None = None


@dataclass(slots=True)
class DemoState:
    organization_id: str
    run: str
    #: False until the seed is complete.
    ready: bool = False
    vehicles: dict[str, DemoTracker] = field(default_factory=dict)


class DemoStore:
    def __init__(self, folder: Path) -> None:
        self._folder = folder

    def load(self, organization_id: UUID) -> DemoState | None:
        return self._read(self._file(str(organization_id)))

    def all(self) -> list[DemoState]:
        found = (self._read(file) for file in sorted(self._folder.glob("*.json")))
        return [state for state in found if state is not None]

    def save(self, state: DemoState) -> None:
        self._write(self._file(state.organization_id), asdict(state))

    def places(self, state: DemoState) -> dict[str, float]:
        """How far the traffic has come: kilometres by vehicle."""
        try:
            found: dict[str, float] = json.loads(self._places(state).read_text(encoding="utf-8"))
        except FileNotFoundError:
            return {}
        return found

    def save_places(self, state: DemoState, places: dict[str, float]) -> None:
        """In a file of its own, so that the traffic never writes tokens."""
        self._write(self._places(state), places)
        if not self._file(state.organization_id).exists():
            self._places(state).unlink(missing_ok=True)  # reset at this moment

    def forget(self, organization_id: UUID) -> None:
        for file in self._folder.glob(f"{organization_id}.*"):
            file.unlink(missing_ok=True)

    def _places(self, state: DemoState) -> Path:
        return self._folder / f"{UUID(state.organization_id)}.{state.run}.places"

    def _write(self, file: Path, content: object) -> None:
        self._folder.mkdir(parents=True, exist_ok=True)
        draft = file.with_suffix(".new")
        # Readable by the owner only from the start; renamed when it is complete.
        with os.fdopen(os.open(draft, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as out:
            json.dump(content, out)
        draft.replace(file)

    def _file(self, organization_id: str) -> Path:
        return self._folder / f"{UUID(organization_id)}.json"

    @staticmethod
    def _read(file: Path) -> DemoState | None:
        try:
            data = json.loads(file.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return None
        vehicles = {key: DemoTracker(**item) for key, item in data.pop("vehicles").items()}
        return DemoState(**data, vehicles=vehicles)
