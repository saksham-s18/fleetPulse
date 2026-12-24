# shellcheck shell=bash
# Shared by backup.sh, restore.sh and rehearse.sh.
#
# Connections use libpq's own environment (PGHOST, PGPORT, PGUSER, PGDATABASE,
# and PGPASSFILE or its variable form), never arguments: arguments are visible
# to every user of the host.

log() { printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" >&2; }
die() { log "ERROR: $*"; exit 1; }

sql() { psql --no-psqlrc --quiet --tuples-only --no-align --set ON_ERROR_STOP=1 "$@"; }

require_tools() {
  local tool
  for tool in psql "$@" sha256sum; do
    command -v "$tool" >/dev/null || die "$tool is not installed (the postgres:16-alpine image has it)"
  done
}

# "rows <table> <count>" for every table, in a stable order.
# \gexec runs each generated statement; the counts are exact, not estimates.
COUNT_ROWS="SELECT format('SELECT %L, count(*) FROM %I.%I', 'rows ' || relname, nspname, relname)
FROM pg_class JOIN pg_namespace n ON n.oid = relnamespace
WHERE relkind = 'r' AND nspname = 'public' ORDER BY relname COLLATE \"C\" \\gexec"

SCHEMA_REVISION="SELECT 'revision ' || string_agg(version_num, ',' ORDER BY version_num) FROM alembic_version;"
