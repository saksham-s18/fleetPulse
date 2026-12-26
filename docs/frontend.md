# Control tower

The control tower is FleetPulse's web application for dispatchers, fleet managers and
analysts. It lives in [`frontend/`](../frontend) and uses only the public API: every
figure, position and permission comes from the backend, and nothing on screen is made up.

- [What it covers](#what-it-covers)
- [Run it locally](#run-it-locally)
- [Configuration](#configuration)
- [How it is built](#how-it-is-built)
- [Sessions and security](#sessions-and-security)
- [Organizations and roles](#organizations-and-roles)
- [How current the screens are](#how-current-the-screens-are)
- [Tests](#tests)
- [Deploy](#deploy)
- [Limits](#limits)

![Overview: alerts, key figures and trends](images/overview.jpg)

| | |
| --- | --- |
| ![A geofence with its crossings and the vehicles inside](images/geofence.jpg) | ![Drawing a route](images/route-new.jpg) |
| ![Planned route and the way actually driven](images/route.jpg) | ![Maintenance of the fleet](images/maintenance.jpg) |
| ![Members of the organization](images/members.jpg) | |

## What it covers

| Page | For |
| --- | --- |
| Overview | What needs attention, the last 30 days against the 30 before, open shipments, the state of the fleet, recent activity |
| Live map | Newest position of each vehicle, marked live, stale, offline or never reported; filters; details of one vehicle |
| Alerts, Notifications | Acknowledge and resolve alerts; inbox, unread count, preferences |
| Shipments | Create, edit, assign, plan a route, start, deliver, cancel; progress, expected arrival and why, map, events, assignments |
| Vehicles, Drivers | Profiles, status, usual driver, maintenance, trips and stops, deliveries, changes |
| Devices | Registry, vehicle, health, credentials (issue, replace, revoke), suspicious use |
| Analytics | The [M10 figures](analytics.md) by period, for the fleet or one vehicle, driver or shipment; CSV |
| Reports | Schedules and produced files |
| Routes | Draw a route by pressing on the map or by coordinates, move and reorder stops, new versions, use for a shipment; planned route against the way driven, deviations |
| Geofences | Draw a circle or polygon, for the fleet or one vehicle; waiting time, notifications; entries and exits, vehicles inside |
| Maintenance | Work of the whole fleet: overdue, due soon, later, in the workshop, service history; schedule, start, complete, cancel |
| Organization | Settings, members and roles, invitations, transfer of ownership, closing, activity (audit history) |
| Invitation, Create an organization | Joining with an account or a new one; signing up, where the installation allows it |

## Run it locally

To use the application rather than change it, start [everything with one command](local.md).

You need Node.js 22.12 or later and a running API ([README](../README.md#run-the-application)).

```bash
cd frontend
npm ci
npm run dev        # http://localhost:5173
```

The development server forwards `/api` to `http://127.0.0.1:8000`. For another address:

```bash
FLEETPULSE_API_URL=http://127.0.0.1:8010 npm run dev
```

Sign in with an account that belongs to an organization
([provisioning](../README.md#provisioning-and-administration),
[organizations](organizations.md)).

To see it with data, start the backend of the end-to-end tests instead. It creates a
database of its own, `fleetpulse_e2e`, with a fleet that is on the road, and never
touches another one or reads `.env`:

```bash
E2E_DATABASE_URL=postgresql+asyncpg://user:password@127.0.0.1:5432/any \
E2E_REDIS_URL=redis://127.0.0.1:6380/9 python frontend/e2e/backend.py     # port 8010
```

Its accounts are listed in [`frontend/e2e/backend.py`](../frontend/e2e/backend.py).

| Command | Does |
| --- | --- |
| `npm run build` | Type check and production build into `dist/` |
| `npm run preview` | Serves `dist/` with the security policy of production at `http://127.0.0.1:4173` |
| `npm run lint`, `npm run format:check`, `npm run typecheck` | Static checks |
| `npm test` | Component and integration tests |
| `npm run test:e2e` | Browser tests against the real API |
| `npm run api:types` | Regenerates the API types and role permissions after a backend change |
| `npm run api:check` | Fails when they are out of date |

## Configuration

The application reads `/config.json` when it starts, so one build serves every
environment. The file is public and must never hold a secret.

| Key | Default | Meaning |
| --- | --- | --- |
| `mapTiles` | `null` | `{ "url", "attribution" }` of a raster tile server, or `null` for built-in country outlines |
| `liveRefreshSeconds` | `15` | How often the live map asks for positions; at least 5 |
| `selfRegistration` | `false` | Whether the sign-in page offers to create an organization. The backend decides whether it is possible: `ORGANIZATION_SELF_REGISTRATION_ENABLED` |

`frontend/public/config.json` (development) names OpenStreetMap's public server, which is
meant for light use only. The container image has no tile server: a tile server learns
which places are looked at, so choosing one is your decision.

Variables of the development server and the container:

| Variable | Default | Meaning |
| --- | --- | --- |
| `FLEETPULSE_API_URL` | `http://127.0.0.1:8000` | Where `/api` is forwarded to, without a trailing slash |
| `MAP_TILE_ORIGIN` | empty | Container only: origin of the tile server, for the content security policy |

One backend setting belongs to the application: `AUTH_SESSION_COOKIE_SECURE`
([below](#sessions-and-security)).

## How it is built

React 19 and TypeScript, built with Vite; TanStack Query for server data, React Router,
Leaflet for maps. Charts are drawn by the application itself (SVG).

```text
frontend/
|-- src/api/          # Typed client, errors, session, caching. schema.d.ts is generated
|-- src/auth/         # Sign-in, choice of organization, access (`useAccess`)
|-- src/app/          # Routes with the permissions they need, navigation
|-- src/components/   # Tables, forms, dialogs, filters, states, status marks
|-- src/charts/       # Line, bar and stacked charts, each with a table view
|-- src/features/     # One folder per area: map, shipments, vehicles, analytics, ...
|-- src/lib/          # Formats, time zones, hooks
|-- src/test/         # Fake API for component tests
|-- e2e/              # Browser tests and the backend they run against
`-- docker/           # nginx configuration, default config.json, image check
```

- **The contract is generated.** `src/api/schema.d.ts` comes from the backend's OpenAPI
  document. A request the API does not offer does not compile, and CI fails when the
  committed file differs from the backend.
- **One way to call the API.** `call(api.GET(...))` returns data or throws an `ApiError`
  with the API's code, message and field problems. Forms show a problem next to the field
  the API names.
- **Rules stay in the backend.** Expected arrival, delays, utilization and allowed status
  changes are computed there. The application explains and formats them.
- **Every list and figure has five states:** loading, empty, no match for the filters,
  failed (with a retry), and shown but no longer updating.
- **Filters are in the address**, so a view can be reloaded, bookmarked and shared.
- **Times** are shown in the time zone of the organization, not of the browser.

## Sessions and security

The browser never holds a long-lived credential that a script can read:

| Token | Where | Lifetime |
| --- | --- | --- |
| Access token | Memory of the page | `AUTH_ACCESS_TOKEN_TTL_SECONDS` |
| Refresh token | Cookie `fleetpulse_session`: `HttpOnly`, `Secure`, `SameSite=Strict`, only sent to `/api/v1/auth/session` | `AUTH_REFRESH_TOKEN_TTL_SECONDS` |

Four endpoints were added for this. They issue the same tokens as `/auth/login` and
`/auth/refresh`, which are unchanged:

| Endpoint | Does |
| --- | --- |
| `POST /api/v1/auth/session` | Signs in; sets the cookie and returns only an access token |
| `POST /api/v1/auth/session/refresh` | Rotates the cookie and returns a new access token |
| `GET /api/v1/auth/session` | Who is signed in, the organization and the permissions there |
| `DELETE /api/v1/auth/session` | Signs out |

The three that change something require the header `X-FleetPulse-Client`. Another site
cannot send it, because the API approves no cross-origin request.

- Using a rotated refresh token twice revokes all sessions of the user. The application
  therefore renews one at a time, across tabs and interrupted reloads.
- Signing out in one tab signs out all of them. Signing in as somebody else reloads them.
- A device credential is shown once, in a dialog, and is not stored.
- The web server sends a strict content security policy: no inline scripts or styles, and
  no other origins apart from the tile server you name.

`Secure` cookies work on `http://localhost`. For development over plain HTTP under another
host name, set `AUTH_SESSION_COOKIE_SECURE=false`; staging and production refuse it.

## Organizations and roles

Each request names the organization it is for, and the backend decides whether it is
allowed. The application only avoids offering what would be refused:

- Navigation, pages and buttons follow the permissions the session endpoint returns for
  the current organization.
- Data is cached per user and organization. Changing the organization discards the cache,
  and answers that arrive late with it.
- The choice belongs to the tab, so two tabs can show two organizations.
- After a refusal the permissions are read again. A person whose membership has ended, or
  whose organization was suspended, sees that instead of errors.

## How current the screens are

| What | Asked again |
| --- | --- |
| Positions on the live map | Every `liveRefreshSeconds` |
| Alerts; an open shipment, vehicle or device | Every 30 seconds |
| Notifications and their count, the list of shipments, report files | Every minute |
| Figures of the overview | Every 2 minutes |
| Vehicle names and types on the map | Every 5 minutes |
| Other data | When a page opens or gets the focus, if older than 15 seconds; after each change |

Nothing is asked for while the tab is in the background.

A position is **live** until the organization's `gps_stale_after_seconds`, then **stale**,
and **offline** after `device_offline_after_seconds`. Its age keeps counting between
updates, so a position never looks newer than it is. When updates fail, the map says so
and shows how old it is.

Analytics show the period, the time zone and whether the last day is still running. A rate
without enough data reads "Not enough data", not 0%.

## Tests

| Tests | Cover | Need |
| --- | --- | --- |
| `npm test` | Sessions, organizations, roles, forms, live positions, analytics, notifications against a fake API; formats, periods, scales | Nothing |
| `npm run test:e2e` | Real sign-in, two organizations, roles, the way of a shipment, equipping a vehicle, live positions, geofences from drawing to notification, routes from drawing to deviation, maintenance, members and invitations, exports, accessibility (axe, light and dark), narrow windows, keyboard | PostgreSQL, Redis, Chrome |

The fake API grants each role what the backend grants it: `src/test/roles.json` is
generated and checked together with the types.

```bash
docker compose up -d --wait postgres redis
cd frontend
E2E_DATABASE_URL=postgresql+asyncpg://user:password@127.0.0.1:5432/any \
E2E_REDIS_URL=redis://127.0.0.1:6380/9 npm run test:e2e
```

The browser tests start the backend and the production build themselves, block every
other origin, and fail on any script error or 5xx answer. `E2E_CHANNEL` selects another
installed browser, `PYTHON` another interpreter.

## Deploy

[`frontend/Dockerfile`](../frontend/Dockerfile) builds an unprivileged nginx image that
serves the files and forwards `/api`:

```bash
docker build -t fleetpulse-web:1 frontend
docker run --rm -p 8080:8080 -e FLEETPULSE_API_URL=http://api.internal:8000 fleetpulse-web:1
bash frontend/docker/check.sh fleetpulse-web:1     # headers, caching, proxy, read-only
```

- **One origin.** The API sends no CORS headers, so the application and `/api` must be
  served under the same origin. If your ingress routes `/api` to the API itself, the
  image only has to serve the files.
- **HTTPS is required** outside localhost, or browsers drop the session cookie. TLS ends at
  your ingress; the image adds `Strict-Transport-Security` when the ingress says so with
  `X-Forwarded-Proto: https`.
- **`TRUSTED_PROXY_CIDRS`** of the API must cover this proxy and the ingress. Otherwise all
  users share one address for the [sign-in limit](reliability.md).
- **Health:** `GET /healthz`. The root file system can be read-only if `/tmp` and
  `/etc/nginx/conf.d` are writable.
- **Map tiles:** mount your own file over `/usr/share/nginx/html/config.json` and set
  `MAP_TILE_ORIGIN` to the origin in it.

On Kubernetes the Helm chart does all of this (`web` and `ingress`): the Ingress sends
`/api` to the API and everything else to this image, so the image needs no entry of its own
in `TRUSTED_PROXY_CIDRS`. Map tiles are the values `web.mapTiles.url` and `attribution`.
See [`releases.md`](releases.md#first-installation).

## Limits

Not in the application, although the API offers it: creating and suspending organizations
as a platform administrator, and dead-letter and replay operations.

Not possible with the API as it is:

- **Routes are straight lines between the stops, not roads**, and so are their distance
  and duration. The page says so. A path along roads can be supplied through the API.
- **A vehicle gets a route through a shipment**, not directly.
- **Maintenance is planned one job at a time.** Nothing repeats by itself.
- **A password cannot be reset by e-mail.**
- **Places are entered as coordinates.** There is no address search.
- **Positions are polled.** There is no push channel.
- **The live map shows up to 3,000 vehicles** and says when some are missing.
