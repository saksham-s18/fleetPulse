#!/usr/bin/env bash
# Checks the backup scripts against a database server on which this script may
# create and drop databases of its own (fleetpulse_backup_check_*). Used by CI.
#
#   PGHOST=... PGUSER=... PGDATABASE=<a migrated FleetPulse database> ops/backup/check.sh
#
# Not as root: verify.sh starts a PostgreSQL server, which refuses that.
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

# -- Unattended backups ---------------------------------------------------------
expect() { # expect <what> <expected> <actual>
  if [ "$2" = "$3" ]; then
    echo "ok   $1"
  else
    echo "FAIL ($1)"
    diff <(echo "$2") <(echo "$3") || true
    failures=$((failures + 1))
  fi
}
listing() { (cd "$1" && find . -type f | sed 's|^./||' | sort); }

# In a server of its own: nothing of the PG* environment may be needed or used.
env -i PATH="$PATH" PGHOST=nowhere.invalid "$here/verify.sh" "$dump"
expect "a verified backup is marked" yes "$([ -s "${dump%.dump}.verified" ] && echo yes || echo no)"
refused "verifying a damaged dump" "checksum mismatch" "$here/verify.sh" "$work/damaged.dump"
refused "verifying a dump that is incomplete" "differs from the manifest" "$here/verify.sh" "$work/short.dump"
expect "neither is marked" "" "$(find "$work" -name 'damaged.verified' -o -name 'short.verified')"

# Half a year of daily backups, invented: retention looks at names only.
old="$work/old"
mkdir "$old"
day="$(date -u -d 2026-01-01 +%s)"
while [ "$day" -le "$(date -u -d 2026-06-30 +%s)" ]; do
  touch "$old/fleetpulse-$(date -u -d "@$day" +%Y%m%d)T020000Z".{dump,manifest,verified}
  day=$((day + 86400))
done
touch "$old/notes.txt" "$old/other-20260101T020000Z.dump" # not ours
rm "$old/fleetpulse-20260629T020000Z.verified"           # failed verification, recent
rm "$old/fleetpulse-20260510T020000Z.manifest"           # interrupted, long ago
before="$(listing "$old")"
PGDATABASE=fleetpulse "$here/prune.sh" --dry-run "$old" 2>/dev/null
expect "a dry run deletes nothing" "$before" "$(listing "$old")"
PGDATABASE=fleetpulse KEEP_DAILY=7 KEEP_WEEKLY=4 KEEP_MONTHLY=12 "$here/prune.sh" "$old" 2>/dev/null
kept="$(listing "$old" | sed -nE 's/^fleetpulse-2026([0-9]{4})T.*\.dump$/\1/p' | tr '\n' ' ')"
# 7 days with a verified backup, the last of 4 weeks and of 6 months, and the
# unverified one that is still recent.
expect "retention keeps days, weeks and months" \
  "0131 0228 0331 0430 0531 0614 0621 0623 0624 0625 0626 0627 0628 0629 0630 " "$kept"
expect "retention removes whole backups" "15 dump 15 manifest 14 verified" \
  "$(listing "$old" | sed -n 's/^fleetpulse-.*\.//p' | sort | uniq -c | awk '{printf "%s%s %s", s, $1, $2; s=" "}')"
expect "retention leaves other files alone" "notes.txt other-20260101T020000Z.dump" \
  "$(listing "$old" | grep -v '^fleetpulse-' | tr '\n' ' ' | sed 's/ $//')"
rm "$old"/*.verified
before="$(listing "$old")"
refused "retention without a verified backup" "nothing is deleted" \
  env PGDATABASE=fleetpulse "$here/prune.sh" "$old"
expect "and nothing was deleted" "$before" "$(listing "$old")"

nightly="$work/nightly"
"$here/scheduled.sh" "$nightly"
expect "the scheduled job leaves one verified backup" "dump manifest verified" \
  "$(listing "$nightly" | sed 's/.*\.//' | tr '\n' ' ' | sed 's/ $//')"
refused "a scheduled backup of a database that is gone" "" \
  env PGDATABASE=fleetpulse_backup_check_gone "$here/scheduled.sh" "$nightly"
expect "the last good backup stays" 3 "$(listing "$nightly" | wc -l | tr -d ' ')"

[ "$failures" = 0 ] || die "$failures check(s) failed"
echo "all backup checks passed"
