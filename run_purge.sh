#!/usr/bin/env bash
# Nightly wrapper for purge_old_by_id.js — meant to be called from cron.
#
#  - loads settings (incl. MONGO_URI with credentials) from a chmod-600 env file
#  - refuses to start if a previous run is still going (flock)
#  - writes one log file per day, deletes logs older than LOG_RETENTION_DAYS
#  - exits non-zero and prints to stderr on failure, so cron's MAILTO / your monitoring sees it
#
# Env file location: $PURGE_ENV_FILE, default ./purge.env next to this script.

set -uo pipefail
export PATH=/usr/local/bin:/usr/bin:/bin

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
ENV_FILE=${PURGE_ENV_FILE:-$SCRIPT_DIR/purge.env}

die() { echo "run_purge: $*" >&2; exit 1; }

[[ -r "$ENV_FILE" ]] || die "cannot read env file $ENV_FILE"
perm=$(stat -c %a "$ENV_FILE")
[[ "$perm" == 600 || "$perm" == 400 ]] || die "$ENV_FILE has mode $perm; it holds credentials, run: chmod 600 $ENV_FILE"

set -a
# shellcheck source=/dev/null
. "$ENV_FILE"
set +a

: "${MONGO_URI:?MONGO_URI not set in $ENV_FILE}"
: "${DB:?DB not set in $ENV_FILE}"
: "${COLLECTION:?COLLECTION not set in $ENV_FILE}"
: "${DAYS:?DAYS not set in $ENV_FILE}"
LOG_DIR=${LOG_DIR:-/var/log/mongo-purge}
LOG_RETENTION_DAYS=${LOG_RETENTION_DAYS:-30}
MONGOSH=${MONGOSH:-mongosh}

command -v "$MONGOSH" >/dev/null || die "mongosh not found (set MONGOSH= in $ENV_FILE)"
mkdir -p "$LOG_DIR" || die "cannot create $LOG_DIR"
LOG="$LOG_DIR/purge-$(date +%F).log"

exec 9>"$LOG_DIR/.purge.lock"
if ! flock -n 9; then
  echo "$(date -Is) previous run still active, skipping" >>"$LOG"
  exit 0
fi

echo "$(date -Is) ===== start (host $(hostname)) =====" >>"$LOG"
"$MONGOSH" --nodb --quiet --file "$SCRIPT_DIR/purge_old_by_id.js" >>"$LOG" 2>&1
rc=$?
echo "$(date -Is) ===== end rc=$rc =====" >>"$LOG"

find "$LOG_DIR" -maxdepth 1 -name 'purge-*.log' -mtime +"$LOG_RETENTION_DAYS" -delete

if (( rc != 0 )); then
  echo "run_purge: purge failed with rc=$rc, last lines of $LOG:" >&2
  tail -n 20 "$LOG" >&2
fi
exit "$rc"
