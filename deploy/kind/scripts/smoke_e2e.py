"""End-to-end smoke check, executed INSIDE the API pod (stdin of kubectl exec).

API -> Kafka -> gps-worker -> PostgreSQL/Redis -> API:
  1. log in with the bootstrap administrator (credentials read from the pod's
     own environment, so they never leave the cluster),
  2. create a vehicle,
  3. ingest one GPS event (202 = acknowledged by Kafka),
  4. poll the live-location API until the gps-worker has projected it.

Standard library only. Exit code 0 on success.
"""

import json
import os
import sys
import time
import urllib.error
import urllib.request
import uuid
from datetime import UTC, datetime

BASE = os.environ.get("SMOKE_BASE_URL", "http://127.0.0.1:8000")
HOST = os.environ.get("SMOKE_HOST", "localhost")
TIMEOUT_SECONDS = float(os.environ.get("SMOKE_E2E_TIMEOUT", "90"))


def call(method: str, path: str, body: object | None = None, token: str | None = None):
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(BASE + path, data=data, method=method)
    request.add_header("Host", HOST)
    if data is not None:
        request.add_header("Content-Type", "application/json")
    if token:
        request.add_header("Authorization", f"Bearer {token}")
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, json.loads(response.read() or b"null")
    except urllib.error.HTTPError as exc:
        return exc.code, None


def main() -> int:
    email = os.environ.get("AUTH_BOOTSTRAP_ADMIN_EMAIL")
    password = os.environ.get("AUTH_BOOTSTRAP_ADMIN_PASSWORD")
    if not email or not password:
        print("e2e: SKIPPED (no bootstrap administrator configured)")
        return 0

    status, tokens = call("POST", "/api/v1/auth/login", {"email": email, "password": password})
    print(f"e2e: login -> {status}")
    if status != 200:
        return 1
    token = tokens["access_token"]

    registration = f"KIND-{uuid.uuid4().hex[:8].upper()}"
    status, vehicle = call(
        "POST",
        "/api/v1/vehicles",
        {"registration_number": registration, "vehicle_type": "truck"},
        token,
    )
    print(f"e2e: create vehicle {registration} -> {status}")
    if status != 201:
        return 1
    vehicle_id = vehicle["id"]

    event = {
        "event_id": str(uuid.uuid4()),
        "vehicle_id": vehicle_id,
        "latitude": 52.52,
        "longitude": 13.405,
        "speed_kmph": 42.0,
        "heading": 90.0,
        "recorded_at": datetime.now(UTC).isoformat(),
    }
    status, _ = call("POST", "/api/v1/locations", event, token)
    print(f"e2e: ingest GPS event -> {status}")
    if status != 202:
        return 1

    deadline = time.monotonic() + TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        status, location = call("GET", f"/api/v1/locations/{vehicle_id}", token=token)
        if status == 200:
            print(f"e2e: live location projected by gps-worker -> 200 ({location})")
            return 0
        time.sleep(2)
    print(f"e2e: live location not available after {TIMEOUT_SECONDS:.0f}s (last {status})")
    return 1


if __name__ == "__main__":
    sys.exit(main())
