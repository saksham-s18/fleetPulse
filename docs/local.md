# FleetPulse on your computer

One command starts the whole application: the web application, the API, all workers,
PostgreSQL, Kafka and Redis. It needs Docker and nothing else: no account, no `.env` file,
no Python or Node.js.

- [Start](#start)
- [First steps](#first-steps)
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

## Vehicles that move

Positions come from devices in the vehicles. If you have none, the simulator reports for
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

Together they use about 1 GB, not the sum of the limits. The databases start first, then
the migration, the API, and at last the workers and the web application.

## Data and passwords

Everything is kept in four volumes that belong to this stack: `fleetpulse-local_postgres`,
`_kafka`, `_redis` and `_secrets`. The passwords of the database and of the sessions are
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
