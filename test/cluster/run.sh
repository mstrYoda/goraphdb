#!/bin/sh
# Cluster integration test: replication, cache freshness, deletes, concurrent
# updates, follower restart, leader failover (ID reuse) and old-leader rejoin.
#
# Usage (from anywhere):
#   test/cluster/run.sh                 # build image from the working tree, run once
#   RUNS=5 test/cluster/run.sh          # repeat (flakiness check)
#   SKIP_BUILD=1 IMAGE=my:tag test/cluster/run.sh
#   MODE=raft test/cluster/run.sh       # Raft replication mode (compose.raft.yml)
#
# Requires docker (with compose) and python3. Logs of a failed run are kept
# in test/cluster/last-failure/.
set -u
here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../.." && pwd)"
IMAGE="${IMAGE:-goraphdb-cluster-test}"
RUNS="${RUNS:-1}"
MODE="${MODE:-wal}"
export IMAGE MODE
case "$MODE" in
  wal) compose_file="$here/compose.yml" ;;
  raft) compose_file="$here/compose.raft.yml" ;;
  *) echo "unknown MODE=$MODE (wal|raft)"; exit 2 ;;
esac
project=gdbit

if [ -z "${SKIP_BUILD:-}" ]; then
  docker build -q -f "$here/Dockerfile" -t "$IMAGE" "$root" >/dev/null || exit 1
fi

compose() { docker compose -p "$project" -f "$compose_file" "$@"; }
export COMPOSE_FILE_PATH="$compose_file"

failed=0
i=1
while [ "$i" -le "$RUNS" ]; do
  echo "=== run $i/$RUNS (mode=$MODE)"
  compose --profile join down -v >/dev/null 2>&1
  compose up -d >/dev/null 2>&1 || { echo "compose up failed"; exit 1; }
  if ! python3 "$here/cluster_it.py"; then
    failed=$((failed + 1))
    rm -rf "$here/last-failure"; mkdir -p "$here/last-failure"
    for n in node1 node2 node3 node4; do docker logs "$project-$n-1" > "$here/last-failure/$n.log" 2>&1; done
  fi
  compose --profile join down -v >/dev/null 2>&1
  i=$((i + 1))
done

echo "=== $((RUNS - failed))/$RUNS runs passed"
[ "$failed" -eq 0 ]
