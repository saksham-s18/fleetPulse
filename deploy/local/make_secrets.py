"""Makes the passwords of the local stack once, inside its own volume.

Nothing is printed and nothing reaches the host. Started by compose.yaml.
"""

import secrets
from pathlib import Path

FOLDER = Path("/run/fleetpulse")

#: How the containers of the application start: with the passwords in their environment.
START = """\
set -eu
password="$(cat /run/fleetpulse/database)"
DATABASE_URL="postgresql+asyncpg://fleetpulse:${password}@postgres:5432/fleetpulse"
AUTH_JWT_SECRET="$(cat /run/fleetpulse/sessions)"
export DATABASE_URL AUTH_JWT_SECRET
exec "$@"
"""

for name in ("database", "sessions"):
    file = FOLDER / name
    if not file.exists():
        # Renamed when it is complete, so that an interrupted start leaves no half password.
        draft = file.with_suffix(".new")
        draft.write_text(secrets.token_hex(32), encoding="ascii")
        draft.rename(file)
(FOLDER / "start").write_text(START, encoding="ascii")
