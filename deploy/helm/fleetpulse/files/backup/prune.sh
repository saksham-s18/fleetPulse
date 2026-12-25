#!/usr/bin/env bash
# Delete the backups of one database that are no longer needed.
#
#   PGDATABASE=fleetpulse ops/backup/prune.sh [--dry-run] <directory>
#
# Keeps the newest backup of each of the last KEEP_DAILY days, KEEP_WEEKLY weeks and
# KEEP_MONTHLY months that have one. Only verified backups count, unless
# REQUIRE_VERIFIED=false. Backups that are interrupted or not verified go once they
# are KEEP_DAILY days older than the newest good one. Without any good backup nothing
# is deleted. Only files with the exact names that backup.sh gives are touched.
set -euo pipefail
. "$(dirname "$0")/common.sh"

dry_run=false
if [ "${1:-}" = "--dry-run" ]; then dry_run=true; shift; fi
directory="${1:?usage: prune.sh [--dry-run] <directory>}"
: "${PGDATABASE:?PGDATABASE must name the database whose backups are pruned}"
daily="${KEEP_DAILY:-7}" weekly="${KEEP_WEEKLY:-4}" monthly="${KEEP_MONTHLY:-12}"
for number in "$daily" "$weekly" "$monthly"; do
  [[ "$number" =~ ^[0-9]{1,4}$ ]] || die "KEEP_* must be whole numbers, not '$number'"
done
[ "$((10#$daily))" -ge 1 ] || die "KEEP_DAILY must be at least 1"

newest_first=()
for file in "$directory/$PGDATABASE"-*.dump; do
  stamp="${file##*/"$PGDATABASE"-}"
  if [[ "$stamp" =~ ^[0-9]{8}T[0-9]{6}Z\.dump$ ]]; then newest_first=("${stamp%.dump}" "${newest_first[@]}"); fi
done

good() {
  local base="$directory/$PGDATABASE-$1"
  [ -f "$base.manifest" ] && { [ "${REQUIRE_VERIFIED:-true}" = false ] || [ -f "$base.verified" ]; }
}

declare -A keep=()
newest_good=""
retain() { # retain <how many> <date format>: the newest good backup of each period
  local left="$1" format="$2" last="" stamp period
  for stamp in "${newest_first[@]}"; do
    [ "$left" -gt 0 ] || return 0
    good "$stamp" || continue
    period="$(date -u -d "${stamp:0:4}-${stamp:4:2}-${stamp:6:2}" "+$format")"
    [ "$period" != "$last" ] || continue
    keep["$stamp"]=1 last="$period" left=$((left - 1))
    newest_good="${newest_good:-$stamp}"
  done
}
retain "$((10#$daily))" %Y-%m-%d
retain "$((10#$weekly))" %G-%V
retain "$((10#$monthly))" %Y-%m
[ -n "$newest_good" ] || die "no good backup of $PGDATABASE in $directory: nothing is deleted"

newest_day="$(date -u -d "${newest_good:0:4}-${newest_good:4:2}-${newest_good:6:2}" +%s)"
limit="$(date -u -d "@$((newest_day - 10#$daily * 86400))" +%Y%m%d)"
removed=0
for stamp in "${newest_first[@]}"; do
  [ -z "${keep[$stamp]:-}" ] || continue
  if ! good "$stamp" && [ "${stamp:0:8}" -ge "$limit" ]; then continue; fi
  removed=$((removed + 1))
  if [ "$dry_run" = true ]; then
    log "would delete $PGDATABASE-$stamp"
  else
    # The dump goes last: if this is interrupted, the rest counts as incomplete.
    rm -f "$directory/$PGDATABASE-$stamp".{verified,manifest}
    rm -f "$directory/$PGDATABASE-$stamp.dump"
  fi
done
# What a killed backup.sh left behind; a running one is younger than a day.
if [ "$dry_run" = false ]; then
  find "$directory" -maxdepth 1 -type d -name '.partial.??????' -mmin +1440 -exec rm -rf {} +
fi
log "retention: ${#keep[@]} kept as daily, weekly or monthly backup, $removed deleted"
