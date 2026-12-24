#!/usr/bin/env bash
# Consistent logical backup of one FleetPulse database.
#
#   PGHOST=... PGUSER=... PGDATABASE=fleetpulse ops/backup/backup.sh <directory>
#
# Writes <database>-<UTC time>.dump (pg_dump custom format, compressed) and a
# .manifest with its checksum, schema revision and exact row counts. The counts
# and the dump read the same snapshot, so they describe the same moment although
# the application goes on writing. Prints the path of the dump.
#
# Both files are renamed into place at the end, the manifest last: a dump
# without a manifest is an interrupted backup and restore.sh refuses it.
set -euo pipefail
. "$(dirname "$0")/common.sh"

directory="${1:?usage: backup.sh <directory>}"
: "${PGDATABASE:?PGDATABASE must name the database to back up}"
require_tools pg_dump
umask 077 # the dump holds personal data and credential hashes
mkdir -p "$directory"

created_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
base="$directory/$PGDATABASE-${created_at//[-:]/}"
[ ! -e "$base.dump" ] || die "$base.dump exists already"
work="$(mktemp -d "$directory/.partial.XXXXXX")"
trap 'rm -rf "$work"' EXIT

# One session holds the snapshot open for as long as pg_dump needs it.
# Bash forgets a coprocess's descriptors when it ends: keep copies.
coproc HOLDER { sql -f - 2>&1; }
holder="$HOLDER_PID"
exec {answers}<&"${HOLDER[0]}" {questions}>&"${HOLDER[1]}"
printf '%s\n' "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;" \
  "SELECT 'snapshot ' || pg_export_snapshot();" >&"$questions"
read -r -t 60 word snapshot <&"$answers" || die "the database did not answer"
[ "$word" = snapshot ] || die "could not export a snapshot: $word $snapshot"

log "dumping $PGDATABASE"
pg_dump --format=custom --no-owner --no-privileges --snapshot="$snapshot" --file="$work/dump"

printf '%s\n' "$SCHEMA_REVISION" "$COUNT_ROWS" "SELECT 'server ' || current_setting('server_version');" \
  "COMMIT;" "\\q" >&"$questions"
{
  echo "created_at $created_at"
  echo "database $PGDATABASE"
  tr '|' ' ' <&"$answers"
  echo "sha256 $(sha256sum "$work/dump" | cut -d' ' -f1)"
} >"$work/manifest"
wait "$holder" || die "the counting session failed: $(tail -n 2 "$work/manifest")"
grep -q '^revision .' "$work/manifest" || die "no schema revision: is $PGDATABASE a FleetPulse database?"
grep -q '^server ' "$work/manifest" || die "reading the row counts failed: $(tail -n 2 "$work/manifest")"
pg_restore --list "$work/dump" >/dev/null || die "the dump cannot be read back"

mv "$work/dump" "$base.dump"
mv "$work/manifest" "$base.manifest"
log "done: $(du -h "$base.dump" | cut -f1), $(grep '^revision ' "$base.manifest")"
echo "$base.dump"
