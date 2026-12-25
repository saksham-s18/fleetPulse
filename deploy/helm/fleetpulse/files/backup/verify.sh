#!/usr/bin/env bash
# Prove that one backup can be restored, away from every real server.
#
#   ops/backup/verify.sh <file.dump>
#
# Starts a PostgreSQL server of its own in a temporary directory (TMPDIR), reachable
# only through a socket there, restores the dump into it with restore.sh and removes
# it again. Needs no connection to the real database and no privilege on it, but room
# for the restored data. Writes <file>.verified when everything matched.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
. "$here/common.sh"

dump="${1:?usage: verify.sh <file.dump>}"
require_tools pg_restore initdb pg_ctl
[ "$(id -u)" != 0 ] || die "PostgreSQL does not run as root: use the image's postgres user"

work="$(mktemp -d)"
cleanup() {
  if [ -f "$work/data/postmaster.pid" ]; then
    pg_ctl -D "$work/data" -m immediate -w stop >/dev/null || true
  fi
  rm -rf "$work"
}
trap cleanup EXIT
started="$(date +%s)"

# Whatever the caller's PG* settings say, this must not reach the real server.
unset "${!PG@}"
export PGHOST="$work" PGUSER=postgres PGDATABASE=postgres
initdb -D "$work/data" -U postgres --auth=trust --encoding=UTF8 --no-locale --no-sync >"$work/log" 2>&1 \
  || die "initdb failed: $(tail -n 5 "$work/log")"
# Nothing here outlives the check, so it need not reach the disk.
pg_ctl -D "$work/data" -l "$work/log" -w -t 120 start >/dev/null \
  -o "-c listen_addresses='' -c unix_socket_directories='$work' -c fsync=off -c full_page_writes=off -c shared_buffers=64MB" \
  || die "the temporary server did not start: $(tail -n 5 "$work/log")"
sql -c "CREATE DATABASE verification TEMPLATE template0"
PGDATABASE=verification "$here/restore.sh" "$dump"

seconds=$(($(date +%s) - started))
marker="${dump%.dump}.verified"
printf 'verified_at %s\nseconds %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$seconds" >"$marker.partial"
mv "$marker.partial" "$marker"
log "verified: $dump can be restored (${seconds}s)"
