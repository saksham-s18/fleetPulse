#!/usr/bin/env bash
# Checks the backup scripts against a database server on which this script may
# create and drop databases of its own (fleetpulse_backup_check_*). Used by CI.
#
#   PGHOST=... PGUSER=... PGDATABASE=<a migrated FleetPulse database> ops/backup/check.sh
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
. "$here/common.sh"
: "${PGDATABASE:?}"
work="$(mktemp -d)"
empty="fleetpulse_backup_check_$$"
source_database="$PGDATABASE"
cleanup() {
  local database
  for database in "$empty" "${empty}_older"; do
    sql -c "DROP DATABASE IF EXISTS \"$database\" WITH (FORCE)" 2>/dev/null || true
  done
  rm -rf "$work"
}
trap cleanup EXIT
failures=0

refused() { # refused <what> <expected message> <command...>
  local what="$1" expected="$2" output
  shift 2
  if output="$("$@" 2>&1)"; then
    echo "FAIL ($what was accepted)"
    failures=$((failures + 1))
  elif ! grep -qF -- "$expected" <<<"$output"; then
    echo "FAIL ($what: wrong error)"
    echo "$output"
    failures=$((failures + 1))
  else
    echo "ok   refused: $what"
  fi
}
into() { local target="$1"; shift; env PGDATABASE="$target" "$here/restore.sh" "$@"; }

"$here/rehearse.sh"
echo "ok   rehearsal"

dump="$("$here/backup.sh" "$work")"
sql -c "CREATE DATABASE \"$empty\" TEMPLATE template0"

refused "a target with data" "is not empty" into "$source_database" "$dump"

cp "$dump" "$work/alone.dump"
refused "a dump without a manifest" "is missing" into "$empty" "$work/alone.dump"

cp "$dump" "$work/damaged.dump"
cp "${dump%.dump}.manifest" "$work/damaged.manifest"
printf 'x' >>"$work/damaged.dump"
refused "a damaged dump" "checksum mismatch" into "$empty" "$work/damaged.dump"

cp "$dump" "$work/short.dump"
sed -E 's/^(rows alembic_version) .*/\1 7/' "${dump%.dump}.manifest" >"$work/short.manifest"
refused "a restore with other row counts" "differs from the manifest" into "$empty" "$work/short.dump"

# The backup taken right before the release that added notifications.
PGDATABASE="$empty" sql -c "DROP TABLE notification_deliveries CASCADE" 2>/dev/null
older="$(PGDATABASE="$empty" "$here/backup.sh" "$work/older" 2>/dev/null)"
sql -c "CREATE DATABASE \"${empty}_older\" TEMPLATE template0"
if output="$(into "${empty}_older" --hold-email "$older" 2>&1)"; then
  echo "ok   a backup from before the notification tables, with --hold-email"
else
  echo "FAIL (a backup from before the notification tables cannot be restored with --hold-email)"
  echo "$output"
  failures=$((failures + 1))
fi

refused "a database without FleetPulse's schema" "" env PGDATABASE=postgres "$here/backup.sh" "$work/other"
if [ -n "$(find "$work/other" -mindepth 1 2>/dev/null)" ]; then
  echo "FAIL (a failed backup left files behind)"
  failures=$((failures + 1))
else
  echo "ok   a failed backup leaves nothing behind"
fi

[ "$failures" = 0 ] || die "$failures check(s) failed"
echo "all backup checks passed"
