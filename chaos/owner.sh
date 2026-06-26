#!/usr/bin/env bash
# Crash or freeze the replica that owns a watch, and show who takes it over.
#
#   chaos/owner.sh kill  [WATCH_ID]   # docker kill (crash), then start it again
#   chaos/owner.sh pause [WATCH_ID]   # docker pause until another replica takes over (zombie), then unpause
#
# WATCH_ID defaults to the newest unfinished watch. Needs `make replicas-up`.
set -euo pipefail
mode=${1:-kill}
psql() { docker exec auspex-postgres-1 psql -U auspex -d auspex -tAc "$1"; }

id=${2:-$(psql "SELECT id FROM watches WHERE state NOT IN ('healthy','rolled_back','flag_off','superseded') ORDER BY id DESC LIMIT 1")}
[ -n "$id" ] || { echo "no unfinished watch"; exit 1; }
read -r owner token < <(psql "SELECT owner_replica, fencing_token FROM watches WHERE id = $id" | tr '|' ' ')
[ -n "$owner" ] || { echo "watch $id has no owner right now; try again in a second"; exit 1; }
last_audit=$(psql "SELECT max(id) FROM audit_log")
container="auspex-$owner-1"

echo "watch $id: owner $owner, token $token"
start=$(date +%s)
case "$mode" in
  kill)  docker kill "$container" >/dev/null; echo "$(date -u +%T) killed $owner" ;;
  pause) docker pause "$container" >/dev/null; echo "$(date -u +%T) froze $owner" ;;
  *) echo "mode must be kill or pause"; exit 2 ;;
esac

while :; do
  read -r now_owner now_token < <(psql "SELECT COALESCE(owner_replica,'-'), fencing_token FROM watches WHERE id = $id" | tr '|' ' ')
  if [ "$now_owner" != "$owner" ] && [ "$now_owner" != "-" ]; then break; fi
  if [ $(( $(date +%s) - start )) -ge 100 ]; then echo "no takeover within 100 s"; break; fi
  sleep 0.5
done
echo "$(date -u +%T) owner now $now_owner, token $now_token ($(( $(date +%s) - start )) s after the $mode)"

if [ "$mode" = pause ]; then
  docker unpause "$container" >/dev/null; echo "$(date -u +%T) unfroze $owner (its late writes must be fenced)"
  sleep 5
else
  docker start "$container" >/dev/null; echo "$(date -u +%T) restarted $owner"
fi

echo; echo "audit since the $mode:"
docker exec auspex-postgres-1 psql -U auspex -d auspex -c \
  "SELECT id, to_char(at,'HH24:MI:SS') AS at, event, actor, fencing_token AS token, details
   FROM audit_log WHERE id > $last_audit AND watch_id = $id ORDER BY id"
