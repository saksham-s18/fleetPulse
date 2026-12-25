#!/usr/bin/env bash
# One unattended backup: make it, prove that it can be restored, delete old ones.
#
#   PGHOST=... PGUSER=... PGDATABASE=fleetpulse ops/backup/scheduled.sh <directory>
#
# Any failure ends it with a non-zero status, before anything is deleted; the
# scheduler has to report that. The Helm chart runs this as a CronJob.
#   VERIFY=false     skip the verification (then retention counts every backup)
#   KEEP_DAILY, KEEP_WEEKLY, KEEP_MONTHLY   see prune.sh
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
. "$here/common.sh"

directory="${1:?usage: scheduled.sh <directory>}"
verify="${VERIFY:-true}"
[ "$verify" = true ] || [ "$verify" = false ] || die "VERIFY must be true or false"

started="$(date +%s)"
dump="$("$here/backup.sh" "$directory")"
if [ "$verify" = true ]; then "$here/verify.sh" "$dump"; fi
REQUIRE_VERIFIED="$verify" "$here/prune.sh" "$directory"
log "backup complete in $(($(date +%s) - started))s: $dump"
