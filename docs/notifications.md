# Notifications and e-mail (M9)

FleetPulse tells the right members of an organization when something about their
fleet changes: in the application, and by e-mail when it is urgent.

- [How it works](#how-it-works)
- [What people are told](#what-people-are-told)
- [Who is told](#who-is-told)
- [Preferences](#preferences)
- [API](#api)
- [E-mail](#e-mail)
- [Invitations by e-mail](#invitations-by-e-mail)
- [Guarantees and failure handling](#guarantees-and-failure-handling)
- [Isolation between organizations](#isolation-between-organizations)
- [Operation](#operation)
- [Limitations](#limitations)

## How it works

```mermaid
flowchart LR
  subgraph producers[Existing processes]
    EV[Evaluation worker]
    AM[Alert monitor]
    API[API: delivery status]
  end
  NW[Notification worker]
  EV & AM & API -- "event, in the transaction<br/>of the change" --> IE[(intelligence_events)]
  NW -- "time-based conditions" --> IE
  IE -- "dispatch" --> N[(notifications)]
  IE -- "dispatch" --> D[(notification_deliveries)]
  N --> INBOX[In-app API]
  D -- "claim, check, send, settle" --> SMTP[E-mail provider]
```

- **One event log.** `intelligence_events` already held every delay, deviation
  and stop. It is now also the outbox: an event that people may care about is
  written with `notification_pending = true` in the same transaction as the
  change it describes. If the change commits, its event cannot be lost; if it
  rolls back, nobody hears of it. There is no second event system and no new
  Kafka topic.
- **One new process**, `python -m app.workers.notification_worker`, runs four
  independent loops:
  1. *dispatch*: events become one notification per recipient and, where wanted,
     one queued e-mail;
  2. *deliver*: queued e-mails are sent;
  3. *maintain*: every `NOTIFICATION_SWEEP_INTERVAL_SECONDS` it looks for
     conditions that nobody causes (a licence expires, maintenance becomes due, a
     device falls silent, a credential is refused often) and exports the queue
     metrics;
  4. *reports*: scheduled analytics reports are produced and announced (see
     [`analytics.md`](analytics.md#scheduled-reports)).
- **GPS ingestion and shipment evaluation never wait** for a notification. They
  write a row that they would write anyway. If the notification worker is down,
  events queue up in PostgreSQL.

## What people are told

| Event | Category | Severity |
|---|---|---|
| `shipment.delayed` | shipment | warning |
| `shipment.severely_delayed` | shipment | critical |
| `shipment.delay_recovered` (only after a delay) | shipment | info |
| `shipment.delivered` | shipment | info |
| `vehicle.route_deviation` | vehicle | warning |
| `vehicle.prolonged_stop` | vehicle | warning |
| `vehicle.inactive` | vehicle | warning |
| `vehicle.geofence_entered` (only if the geofence says so) | vehicle | info |
| `vehicle.geofence_left` (only if the geofence says so) | vehicle | warning |
| `device.disconnected` | device | warning |
| `device.suspicious_activity` | security | critical |
| `maintenance.due` | maintenance | info |
| `maintenance.overdue` | maintenance | warning |
| `driver.license_expiring` | driver | warning |
| `driver.license_expired` | driver | critical |
| `report.ready` | report | info |
| `report.failed` | report | warning |

No storms:

- Only *changes* are events. A shipment that stays delayed produces nothing.
- An event is recorded once per occurrence (`dedupe_key`), however often a sweep
  or a Kafka redelivery repeats it.
- States that can flap (delay, route deviation) are not repeated: entering the
  state that people were last told about within 30 minutes is not news.
- "Severely delayed" to "delayed" and "at risk" to "on time" notify nobody.
- Events older than `NOTIFICATION_MAX_AGE_HOURS` are dropped as history. An
  upgrade or a long outage therefore causes no flood.

Texts name the vehicle, shipment, driver or device. They never contain
coordinates, licence numbers, credentials or key ids.

The same events appear in the history of a vehicle or shipment
(`GET /vehicles/{id}/intelligence/events`). Those about devices, their credentials,
maintenance and drivers are neither listed nor counted there for a caller who may not
read these subjects.

## Who is told

At the moment of dispatch a recipient must have an active account, an active
membership, an active organization **and** the permission to read the subject.
Within that group the member's preference decides. Without one, the role does:

| Category | Told by default |
|---|---|
| shipment, vehicle | dispatcher, fleet manager |
| device, maintenance, driver | fleet manager |
| security | fleet manager, admin, owner |
| report | the recipients chosen in the schedule, whatever their role |

If nobody in the organization has such a role, owners and admins are told instead,
so that no event goes unseen. Analysts are told only what they ask for.

The default is the inbox for every severity and e-mail for critical events only.

## Preferences

Each member chooses per organization and category: in-app and e-mail on or off,
each with a minimum severity.

```bash
curl -s "$API/api/v1/notifications/preferences" -H "Authorization: Bearer $JWT"
curl -s -X PUT "$API/api/v1/notifications/preferences" -H "Authorization: Bearer $JWT" \
  -H 'Content-Type: application/json' -d '{"preferences": [
    {"category": "shipment", "in_app": true, "in_app_min_severity": "info",
     "email": true, "email_min_severity": "warning"}]}'
```

There is no way to read or change another member's preferences, not even for an
owner. `DELETE` returns to the defaults. A category can be switched on only by
someone who may read its subject; a preference never grants access.

## API

All routes act for the caller, in the organization selected for the request
(`X-Organization-ID`, see [`organizations.md`](organizations.md)).

| Method and path | Purpose |
|---|---|
| `GET /api/v1/notifications` | Own inbox, newest first. Filters: `read`, `severity`, `category`, `from`, `to`; paginated |
| `GET /api/v1/notifications/unread-count` | Unread notifications |
| `GET /api/v1/notifications/{id}` | One notification |
| `POST /api/v1/notifications/{id}/read`, `/unread` | Mark one; repeating it changes nothing |
| `POST /api/v1/notifications/read-all` | Mark all as read, optionally those `before` a time |
| `GET`, `PUT`, `DELETE /api/v1/notifications/preferences` | Own preferences |
| `GET /api/v1/notification-deliveries` | E-mail deliveries of the organization (administrators) |
| `POST /api/v1/notification-deliveries/{id}/retry` | Send a failed e-mail again (administrators, audited) |

Somebody else's notification, or one of another organization, is `404`.

## E-mail

`EMAIL_PROVIDER` selects the provider:

| Value | Effect |
|---|---|
| `disabled` (default) | No e-mail is queued or sent. Everything else works. |
| `capture` | Writes each message as an `.eml` file to `EMAIL_CAPTURE_DIR`. For development and tests; refused with `APP_ENV=staging` or `production`. |
| `smtp` | Sends through any SMTP server. |

### Configuring a real provider

Every hosted provider offers an SMTP endpoint. FleetPulse needs no account of its
own and no vendor library.

1. With the provider, verify the sender domain and publish the SPF and DKIM
   records it names; add a DMARC record. Without them messages land in spam.
2. Set the configuration. Credentials come only from the environment or a secret
   store:

   ```
   EMAIL_PROVIDER=smtp
   EMAIL_FROM_ADDRESS=notifications@fleet.example
   APP_PUBLIC_URL=https://app.fleet.example
   SMTP_HOST=smtp.provider.example
   SMTP_PORT=587
   SMTP_SECURITY=starttls     # or tls with port 465
   SMTP_USERNAME=...
   SMTP_PASSWORD=...
   ```

   With Helm use `email.*`; the credentials are in a Secret of their own
   (`email.smtp.existingSecret`) that only the notification worker receives.
3. Restart the notification worker and the API, invite an address of your own with
   `"send_email": true`, and look at `GET /api/v1/notification-deliveries`.

The certificate of the server is always verified. `SMTP_SECURITY=none` is refused
in staging and production, and wherever credentials are configured.

### Delivery states

| Status | Meaning |
|---|---|
| `pending` | Waiting, or waiting for the next attempt |
| `sending` | A worker holds the lease |
| `accepted` | The provider took responsibility for the message. **Not** proof that it arrived: SMTP does not report that |
| `failed` | Refused for good, for example an unknown address |
| `dead` | All attempts used; can be retried |
| `suppressed` | Not sent on purpose; `last_error` says why |

Immediately before sending, the worker checks again whether the member is still
active, may still read the subject and still wants the e-mail, whether the
organization is active, and whether the notification is recent. Otherwise the
message is `suppressed`. A recipient gets at most
`EMAIL_MAX_PER_RECIPIENT_PER_HOUR` notification e-mails per hour; the rest is
`suppressed` as `rate_limited` and is in the inbox, also for members who switched the
inbox off.

## Invitations by e-mail

`"send_email": true` on creating or resending an invitation also e-mails it. If
`APP_PUBLIC_URL` is set, the message has a link that opens the invitation in the web
application. The existing mechanism is unchanged: the API still returns its token once, and only
hashes are stored.

- The e-mail carries a **token of its own**, generated by the worker when it sends
  the message. It is never stored in readable form, neither in the database nor
  in the queue nor in a log. A retry creates a new one and invalidates the last.
- Either token can be used, once in total. Revoking or resending invalidates both.
- `409` if e-mail is disabled, `429` above `EMAIL_MAX_INVITATIONS_PER_DAY` per
  organization, so that an organization cannot be used to send bulk mail.

## Guarantees and failure handling

Delivery is **at least once**. Nothing here is exactly-once end to end.

| Situation | What happens |
|---|---|
| The same event twice, or two workers at once | One notification per recipient: a unique key on event and recipient |
| Worker killed while it dispatches | The transaction rolls back; another run repeats it |
| Worker killed while it sends | The lease expires after `EMAIL_LEASE_SECONDS`, another worker takes over. If the provider had already accepted, the recipient gets the message twice, with the same `Message-ID` |
| Provider unreachable or a temporary refusal | Retried with doubling pauses, `EMAIL_MAX_ATTEMPTS` times (about 5 hours), then `dead` |
| Permanent refusal | `failed` at once, no retries |
| A provider that hangs | Bounded by `SMTP_TIMEOUT_SECONDS`; the inbox is not affected, because dispatch is another loop |
| An event that cannot be processed | Five attempts, then set aside; the others go on. `--requeue-failed` queues it again |
| PostgreSQL down | The worker waits and goes on. Nothing is lost: the queue is in the database |
| Kafka down | No effect on notifications; new GPS events are missing until it returns |
| Redis down | No effect |

## Isolation between organizations

- The owner of an event is written by the database statement that inserts it, from
  the vehicle, shipment or driver it is about. It is never taken from a message.
- The dispatcher compares that owner with the current owner of every subject. A
  mismatch is refused, logged, counted and alerted
  (`FleetPulseNotificationOwnershipMismatch`), and nobody is notified.
- Recipients are read from the memberships of the owning organization only.
- A composite foreign key ties each delivery to a notification of the same
  organization.
- A forged Kafka event that names another organization's shipment is dead-lettered
  by the consumers before anything is evaluated, so it creates neither an event
  nor a notification.

## Operation

```bash
python -m app.workers.notification_worker --metrics-port 9107
python -m app.workers.notification_worker --once            # work off what is due
python -m app.workers.notification_worker --requeue-failed  # after fixing a defect
```

- Several replicas are safe: work is claimed with `FOR UPDATE SKIP LOCKED`.
- `NOTIFICATIONS_ENABLED=false` stops queueing. Without a running worker, set it:
  otherwise events wait, and those younger than the age limit are sent later.
- Retention deletes notifications after `RETENTION_NOTIFICATIONS_DAYS` together
  with their deliveries. The events themselves (`intelligence_events`) have no
  retention policy yet, waiting or not.
- Metrics: `fleetpulse_notification_*` and `fleetpulse_notifications_created_total`,
  shown in the *Notifications* section of the dashboard. Runbooks:
  [Notifications delayed](runbooks.md#runbook-notifications-delayed),
  [E-mail delivery failing](runbooks.md#runbook-e-mail-delivery-failing),
  [Notification events set aside](runbooks.md#runbook-notification-events-set-aside).

## Limitations

- Bounces and spam complaints are not processed; they are visible with the
  provider only. A mistyped address that the provider accepts stays `accepted`.
- Delivery is at least once. A message is sent twice when the worker dies, or cannot
  reach the database for longer than `EMAIL_LEASE_SECONDS`, between the provider's
  answer and recording it, or when the connection breaks before the answer arrives.
  Both copies have the same `Message-ID`.
- SMTP was tested against a local server only, never against a hosted provider. Send
  yourself an invitation before you rely on it.
- E-mails are in English, in the organization's time zone.
- Conditions based on time are noticed at the next sweep, five minutes by default.
- After a database restore, messages sent since the backup are unknown to it. See
  [`backup-recovery.md`](backup-recovery.md#after-a-restore).
- There is no push, SMS, chat or webhook channel and no digest.
