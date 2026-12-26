# FleetPulse on your computer

One command starts the whole application: the web application, the API, all workers,
PostgreSQL, Kafka and Redis. It needs Docker and nothing else: no account, no `.env` file,
no Python or Node.js.

- [Start](#start)
- [First steps](#first-steps)
- [Demo data](#demo-data)
- [Vehicles that move](#vehicles-that-move)
- [Everyday commands](#everyday-commands)
- [Settings](#settings)
- [What runs](#what-runs)
- [Data and passwords](#data-and-passwords)
- [When something does not work](#when-something-does-not-work)
- [What is different from production](#what-is-different-from-production)

## Start

You need Docker with Compose v2.24 or later (Docker Desktop has it), about 2 GB of free
memory and 3 GB of disk space.

```bash
docker compose -f deploy/local/compose.yaml up -d --build --wait
```

Then open <http://localhost:8080>. The first start builds two images and takes a few
minutes; after that it is about half a minute. The command returns when every part reports
that it is healthy.

## First steps

1. Choose **Create an organization** on the sign-in page. The account you make there owns
   the organization.
2. Add a vehicle under **Vehicles** and a driver under **Drivers**.
3. Draw a geofence under **Geofences**, and a route under **Routes**.
4. Create a shipment, assign the vehicle and the driver, give it the route and start it.
5. Plan work under **Maintenance**.
6. Invite others under **Organization → Invitations**. No e-mail is sent: you get a link
   that you pass on. To try it yourself, open it in a private window.

What each page does is described in [`frontend.md`](frontend.md#what-it-covers), what each
role may do in [`organizations.md`](organizations.md#roles-and-permission-matrix).

## Demo data

Fills an organization that you already have with a small, invented haulage company, so that
every page has something to show. You must own the organization or be its admin.

```bash
docker compose -f deploy/local/compose.yaml run --rm demo seed --email you@example.com
```

It asks for your password, works for about four minutes and then prints what it created:

| Records | |
| --- | --- |
| 10 vehicles, `B-FP 101` to `110` | Trucks, vans, a semi-trailer, a minibus, a cargo bike. One is in the workshop, one out of service, one has never reported |
| 8 drivers | One licence expires soon, one has expired, one driver is on leave |
| 10 devices | One in each vehicle, with a credential of its own |
| 20 shipments, `DEMO-1001` to `1020` | 11 delivered (3 of them late), 5 on the road, 1 assigned, 2 waiting, 1 cancelled |
| 5 routes | From Berlin to Hamburg, Leipzig, Dresden and Frankfurt (Oder), and a city round; 3 to 5 stops each |
| 4 geofences | A depot, two destinations, a low-emission zone |
| 10 maintenance records | Done, in progress, planned, overdue, cancelled |

From about 1,500 positions the application itself then works out trips, stops, geofence
crossings, delays, alerts, notifications and a month of figures.

If you belong to several organizations, the command lists them and wants
`--organization <id>`. Running it again changes nothing; after an interruption it continues.
If one of its numbers already exists among your own records, it stops before creating
anything.

### Let the vehicles drive

```bash
docker compose -f deploy/local/compose.yaml up -d traffic      # start
docker compose -f deploy/local/compose.yaml stop traffic       # stop
docker compose -f deploy/local/compose.yaml logs -f traffic    # watch
```

Six vehicles report every five seconds with their own device tokens: five drive back and
forth on the routes of their shipments, one is parked at the depot. They go on from where
they stopped the last time. Start the traffic soon after the seed: vehicles that are
silent for 15 minutes get an alert, which is correct, and is resolved when they report again.

### What to look at

![Live map with the demo's vehicles](images/demo-map.jpg)

Start the traffic first.

1. **Overview**: open shipments, what is overdue, and the last 30 days.
2. **Live map**: six live vehicles. `B-FP 107` has been silent in Leipzig for days.
3. **Shipments → DEMO-1015**: severely delayed after a breakdown and a detour, with the
   route, the way travelled, the expected arrival and its alerts. `DEMO-1014` is a little
   late, `DEMO-1013` is on time.
4. **Mark as delivered** on `DEMO-1016`, then **End assignment**: van `B-FP 104` is free for
   `DEMO-1019` or `DEMO-1020`, which are waiting.
5. **Alerts** and **Notifications**: geofence crossings, long stops, a route deviation,
   maintenance that is due. Review an alert and mark a notification as read.
6. **Vehicles → B-FP 101**: trips, positions and maintenance of one vehicle.
7. **Maintenance**: `B-FP 107` is overdue, `B-FP 108` is in the workshop. Complete that work
   and the vehicle is available again.
8. **Drivers**: Nils Ohlsen's licence expires soon, Amira Haddad's has expired.
9. **Geofences** and **Routes**: open one, change it, and wait for `B-FP 104` to cross it.
10. **Analytics**: choose **Last 30 days**, then the tabs for fleet, shipments, drivers and
    routes.

### Check and remove

```bash
docker compose -f deploy/local/compose.yaml run --rm demo check --email you@example.com
docker compose -f deploy/local/compose.yaml run --rm demo reset --email you@example.com
```

`check` counts the records and makes sure that they belong together and that none is
connected with another organization. It changes nothing.

`reset` removes the demo data, and what was added to it since, such as a service record that
you wrote for a demo vehicle. It asks you to type the name of the organization first. The
organization, its members, your own records and the audit log stay. A demo record that your
own records need, for example a demo vehicle that carries a shipment of yours, stays too and
is listed. The traffic stops by itself. If something else still reports positions for demo
vehicles, or a part of the stack is down, nothing is removed and you can repeat the command.

### How it works

Everything is created through the API as you, and positions go through the API, Kafka and
the workers like those of any tracker. Only what the API cannot do is written to the
database directly: the dates of last month's records and deliveries, since the API only knows
"now". The audit log notes each step, which is how `reset` knows what to remove. Two things
differ from a real past: deliveries that are over have no warnings from the time when they
were late, and utilization is low, because a month has only 26 journeys.

The commands are for this local stack. They refuse to run in staging and production. The
device tokens for the traffic are kept in a volume of their own, `fleetpulse-local_demo`.

## Vehicles that move

Positions come from devices in the vehicles. The [demo data](#demo-data) brings its own. For
vehicles of yours without a device, the simulator reports for
up to five active vehicles, as trackers would, until you press Ctrl+C:

```bash
docker compose -f deploy/local/compose.yaml run --rm simulator --email you@example.com
```

It asks for your password, and you need the role owner, admin or fleet manager, because it
issues each vehicle a device credential called "Simulator". It revokes them when it ends;
if it is killed, they expire after seven days.

| Option | Meaning |
| --- | --- |
| `--vehicles 10` | Up to ten vehicles |
| `--vehicle-id <id>` | This vehicle; can be repeated. The id is in the address of its page |
| `--interval 2` | Seconds between two positions (5) |
| `--duration 600` | Stop after ten minutes |

The vehicles drive round fixed courses in European cities. They do not follow the routes
you draw, so a shipment with a route soon gets a deviation alert, which is correct.

To report a position by hand, or from a tracker of your own, issue a credential under
**Devices** and send it to the API:

```powershell
$position = @{
  event_id = New-Guid; vehicle_id = "<id>"; latitude = 52.52; longitude = 13.405
  speed_kmph = 40; heading = 90; recorded_at = [DateTime]::UtcNow.ToString("o")
}
Invoke-RestMethod -Method Post http://localhost:8080/api/v1/locations `
  -Headers @{ "X-Device-Token" = "fpd_..." } -ContentType application/json `
  -Body ($position | ConvertTo-Json)
```

## Everyday commands

Run them from the repository root, with `docker compose -f deploy/local/compose.yaml` in
front:

| Command | Does |
| --- | --- |
| `ps` | Shows every part and its health |
| `logs -f api` | Follows the log of one part; the names are [below](#what-runs) |
| `stop` | Stops everything. Work at hand is finished first |
| `up -d --wait` | Starts it again |
| `up -d --build --wait` | Starts the current code, after you changed it or pulled a new version. The database is upgraded first |
| `down` | Removes the containers; **keeps** the data |
| `down -v` | Removes the containers **and all data** of this stack: organizations, positions, passwords |

`stop` and `down` leave a running [`traffic`](#let-the-vehicles-drive) alone. Stop it first, or
put `--profile "*"` in front of the command: `docker compose -f deploy/local/compose.yaml
--profile "*" down`.

## Settings

| Setting | How |
| --- | --- |
| Another port | Set `FLEETPULSE_LOCAL_PORT` before the command: `FLEETPULSE_LOCAL_PORT=9000 docker compose ...`; in PowerShell `$env:FLEETPULSE_LOCAL_PORT = 9000` |
| No map from the Internet | In `deploy/local/config.json` set `"mapTiles": null`, then restart `web`. The map then shows country outlines and nothing leaves your computer |
| How often the live map updates | `liveRefreshSeconds` in the same file |
| Settings of the backend | `environment` of `x-app` in `deploy/local/compose.yaml`; all of them are explained in [`.env.example`](../.env.example) |

The street map comes from OpenStreetMap's public server, which therefore learns which
places you look at. It is meant for light use such as this.

## What runs

| Name | Does | Memory limit |
| --- | --- | --- |
| `web` | Serves the application and forwards `/api`. The only part you can reach, and only from this computer | 128 MB |
| `api` | The API | 512 MB |
| `gps-worker` | Stores positions and keeps the live map current | 320 MB |
| `evaluation-worker` | Geofences, route deviation, trips, stops, expected arrival | 320 MB |
| `alert-monitor` | Notices what only shows as time passes, such as silent vehicles | 320 MB |
| `notification-worker` | Notifications, maintenance reminders, scheduled reports | 320 MB |
| `replay-worker`, `dlq-replay-worker` | Repairs that an administrator starts through the API | 320 MB each |
| `postgres`, `kafka`, `redis` | Data, message log, live positions | 512, 768, 192 MB |
| `secrets`, `migrate` | Make the passwords and upgrade the database, then end | |
| `demo`, `traffic` | [Demo data](#demo-data); only when you start them | 320 MB each |

Together they use about 1 GB, not the sum of the limits. The databases start first, then
the migration, the API, and at last the workers and the web application.

## Data and passwords

Everything is kept in volumes that belong to this stack: `fleetpulse-local_postgres`,
`_kafka`, `_redis` and `_secrets`, and `_demo` if you use the demo data. The passwords of the database and of the sessions are
random. They are made at the first start inside `_secrets`, and are never printed or
written to your disk outside Docker.

`compose.yaml` in the repository root is something else: databases for working on the
code, started with `docker compose up` and configured in `.env`. The two share neither
network, ports nor data, and can run side by side.

If you forget the password of the only owner, create another organization. There is no
reset by e-mail.

## When something does not work

| What you see | What to do |
| --- | --- |
| `port is already allocated` | Choose another port ([above](#settings)) |
| `dependency failed to start` or `unhealthy` | `ps -a` shows which part, `logs <part>` why. On a slow computer simply repeat the command |
| A part restarts again and again with exit code 137 | Docker has too little memory: give Docker Desktop at least 4 GB |
| "This site can't be reached" | Use `http`, not `https` |
| Vehicles stay "never reported" | Only devices report positions: start the simulator, or look under **Devices** whether the credential is valid |
| The simulator says that no active vehicle exists | Add a vehicle; one in maintenance does not count |
| `Invalid email or password` from `demo` | Use the account of the web application. After five attempts in a minute, wait a minute |
| "The workers do not process positions" from `demo seed` | `ps` shows whether `gps-worker` and `evaluation-worker` are healthy. Then run the same command again; it continues |
| A geofence shows no crossing | The vehicle must report from inside. With a waiting time set, it must also stay that long |
| The map is grey | The tile server cannot be reached; see [Settings](#settings) |
| An invitation link says it is not valid | It works once, for one address, and for 72 hours. Invite again |

## What is different from production

- Plain HTTP on this computer only, so the session cookie is not marked `Secure`.
- Anybody who can open the page may create an organization.
- One copy of everything, no backups, no monitoring, no e-mail, and Kafka without
  encryption or passwords inside the private Docker network.
- The worker that deletes old data does not run.
- There is no platform administrator, who may start replays and look at dead letters. If you
  need one, add `AUTH_BOOTSTRAP_ADMIN_EMAIL` and `AUTH_BOOTSTRAP_ADMIN_PASSWORD` to the
  `environment` of `x-app` before the very first start, and do not commit that.

Do not publish it to a network. For a real installation, see [`releases.md`](releases.md).
