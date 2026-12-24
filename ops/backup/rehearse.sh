#!/usr/bin/env bash
# Prove that backups of a database can be restored, without touching it.
#
#   PGHOST=... PGUSER=... PGDATABASE=fleetpulse ops/backup/rehearse.sh [file.dump]
#
# Takes a fresh backup (or uses the given one), restores it into a database that
# this script creates, compares schema revision and row counts, and drops that
# database again. PGDATABASE is only read. Needs the CREATEDB privilege; run it
# against a replica or a separate server if production must not carry the load.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
. "$here/common.sh"
: "${PGDATABASE:?PGDATABASE must name the database whose backup is rehearsed}"
require_tools pg_dump pg_restore

source_database="$PGDATABASE"
target="fleetpulse_rehearsal_$(date -u +%Y%m%d%H%M%S)_$$"
work=""
created=false
cleanup() {
  # Only what this run created.
  if [ "$created" = true ]; then
    PGDATABASE="$source_database" sql -c "DROP DATABASE \"$target\" WITH (FORCE)"
  fi
  if [ -n "$work" ]; then rm -rf "$work"; fi
}
trap cleanup EXIT

started="$(date +%s)"
if [ $# -gt 0 ]; then
  dump="$1"
else
  work="$(mktemp -d)"
  dump="$("$here/backup.sh" "$work")"
fi
backed_up="$(date +%s)"
sql -c "CREATE DATABASE \"$target\" TEMPLATE template0"
created=true
PGDATABASE="$target" "$here/restore.sh" "$dump"
finished="$(date +%s)"
log "rehearsal passed: backup $((backed_up - started))s, restore and verification $((finished - backed_up))s"
