#!/usr/bin/env bash
# Restore a backup into a NEW, EMPTY database and prove that it is complete.
#
#   PGHOST=... PGUSER=... PGDATABASE=fleetpulse_restored ops/backup/restore.sh [--hold-email] <file.dump>
#
# Refuses a target that contains any table: this script never overwrites data.
# The restore is one transaction; if it fails, the target stays empty.
#
#   --hold-email  give up the e-mails that were queued when the backup was taken
#                 (state "dead", reason "restored"). They have probably been sent
#                 since. An administrator can still send each of them again.
set -euo pipefail
. "$(dirname "$0")/common.sh"

hold_email=false
if [ "${1:-}" = "--hold-email" ]; then hold_email=true; shift; fi
dump="${1:?usage: restore.sh [--hold-email] <file.dump>}"
manifest="${dump%.dump}.manifest"
: "${PGDATABASE:?PGDATABASE must name the empty database to restore into}"
require_tools pg_restore
[ -f "$dump" ] || die "$dump does not exist"
[ -f "$manifest" ] || die "$manifest is missing: the backup was interrupted or copied incompletely"

expected="$(sed -n 's/^sha256 //p' "$manifest")"
[ "$(sha256sum "$dump" | cut -d' ' -f1)" = "$expected" ] || die "checksum mismatch: $dump is damaged"

tables="$(sql -c "SELECT count(*) FROM pg_class JOIN pg_namespace n ON n.oid = relnamespace
  WHERE relkind IN ('r', 'p', 'v', 'm') AND nspname = 'public'")"
[ "$tables" = 0 ] || die "$PGDATABASE is not empty ($tables tables or views): restore into a new database"

log "restoring the backup of $(sed -n 's/^created_at //p' "$manifest") into $PGDATABASE on ${PGHOST:-the local server}"
pg_restore --exit-on-error --single-transaction --no-owner --no-privileges --dbname="$PGDATABASE" "$dump"

checked="$(mktemp)"
trap 'rm -f "$checked"' EXIT
printf '%s\n' "$SCHEMA_REVISION" "$COUNT_ROWS" | sql | tr '|' ' ' >"$checked"
if ! diff <(grep -E '^(revision|rows) ' "$manifest") "$checked" >&2; then
  die "the restored database differs from the manifest (see above): do not use it"
fi

if [ "$hold_email" = true ] && [ -z "$(sql -c "SELECT to_regclass('public.notification_deliveries')")" ]; then
  log "nothing to hold: the backup is older than the notification tables"
elif [ "$hold_email" = true ]; then
  held="$(sql -c "WITH held AS (
      UPDATE notification_deliveries
      SET status = 'dead', last_error = 'restored', locked_by = NULL, lease_expires_at = NULL
      WHERE status IN ('pending', 'sending') RETURNING 1)
    SELECT count(*) FROM held")"
  log "held $held queued e-mail(s)"
fi
sql -c "ANALYZE" # the planner has no statistics after a restore
log "restored and verified: $(grep -c '^rows ' "$checked") tables, $(awk '/^rows /{n+=$3} END{print n}' "$checked") rows, $(grep '^revision ' "$checked")"
