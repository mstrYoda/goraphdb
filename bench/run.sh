#!/usr/bin/env bash
# Runs the full benchmark: one backend at a time, each on a fresh volume with
# identical resource limits (4 CPUs / 4 GB RAM).
#
# Usage:
#   ./run.sh                 # all three backends sequentially
#   ./run.sh goraphdb        # only goraphdb
#   ./run.sh neo4j
#   ./run.sh age
#
# Environment overrides:
#   WARMUP=1s DURATION=3s CONCURRENCY=16 KEYS=100000 ./run.sh
#   ROUNDS=3 RESULTS=results/2026-12-23-x ./run.sh all
#
# With ROUNDS > 1 every round uses fresh volumes, its files go to
# $RESULTS/round-N, and $RESULTS/<backend>.json holds the medians.
set -euo pipefail

cd "$(dirname "$0")"
ROOT=$(cd .. && pwd)
ROUNDS=${ROUNDS:-1}
RESULTS=${RESULTS:-results}
KEYS=${KEYS:-100000}
OUT=$RESULTS
mkdir -p "$RESULTS" bin

WARMUP=${WARMUP:-1s}
DURATION=${DURATION:-3s}
CONCURRENCY=${CONCURRENCY:-16}
BENCH="$(pwd)/bin/bench"
DATASET="$(pwd)/dataset/out"

compose() { docker compose -f docker-compose.yml "$@"; }

build() {
  echo "==> building bench binaries"
  mkdir -p bin
  (cd "$(cd "$(dirname "$0")" && pwd)" && go build -o bin/bench ./cmd/bench && go build -o bin/age-loader ./cmd/age-loader)
  echo "==> building goraphdb image"
  compose build goraphdb
}

gen() {
  echo "==> generating dataset"
  go run ./cmd/dataset-gen -out dataset/out
}

now_ms() { python3 -c 'import time; print(int(time.time()*1000))'; }

wait_http() {
  local url=$1 tries=${2:-120}
  for _ in $(seq 1 "$tries"); do
    if curl -sf -o /dev/null --max-time 2 "$url"; then return 0; fi
    sleep 1
  done
  echo "timeout waiting for $url" >&2
  return 1
}

wait_neo4j() {
  for _ in $(seq 1 180); do
    if compose exec -T neo4j cypher-shell -u neo4j -p benchpass "RETURN 1" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "timeout waiting for neo4j" >&2
  return 1
}

wait_age() {
  # pg_isready can succeed during first-boot initdb before the init process
  # finishes and restarts PostgreSQL. Wait for the bench DB + AGE extension,
  # then allow the final restart to settle and probe again.
  for _ in $(seq 1 180); do
    if compose exec -T age psql -U bench -d bench -tAc "SELECT 1 FROM pg_extension WHERE extname='age'" 2>/dev/null | grep -q 1; then
      sleep 2
      if compose exec -T age psql -U bench -d bench -tAc "SELECT 1" >/dev/null 2>&1; then
        return 0
      fi
    fi
    sleep 1
  done
  echo "timeout waiting for age" >&2
  return 1
}

container_of() { compose ps -q "$1"; }

# capture_resources <service> <disk-path> <volume-name> <phase>
capture_resources() {
  local svc=$1 diskpath=$2 vol=$3 phase=${4:-idle}
  local out="$OUT/resources-${svc}.txt"
  [ "$phase" = "idle" ] || out="$OUT/resources-${svc}-post.txt"
  : >"$out"
  local cid
  cid=$(container_of "$svc")
  {
    echo "backend=$svc"
    echo "phase=$phase"
    echo "timestamp=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "container=$(docker inspect -f '{{.Name}}' "$cid" | sed 's#^/##')"
    echo "image=$(docker inspect -f '{{.Config.Image}}' "$cid")"
    echo "mem_limit=$(docker inspect -f '{{.HostConfig.Memory}}' "$cid")"
    echo "nano_cpus=$(docker inspect -f '{{.HostConfig.NanoCpus}}' "$cid")"
    echo "--- docker stats ($phase) ---"
    docker stats --no-stream --format '{{.MemUsage}} | {{.MemPerc}} | {{.CPUPerc}} | {{.BlockIO}}' "$cid"
    if [ "$phase" = "idle" ]; then
      echo "--- disk usage ---"
      case "$svc" in
        goraphdb)
          docker run --rm -v "${vol}:/data:ro" golang:1.24-alpine du -sb /data
          ;;
        *)
          compose exec -T "$svc" du -sb "$diskpath"
          ;;
      esac
    fi
  } >>"$out"
  cat "$out"
}

run_goraphdb() {
  local svc=goraphdb vol=graphbench_goraphdb_data
  echo
  echo "################ goraphdb ################"
  compose rm -sf "$svc" >/dev/null 2>&1 || true
  docker volume rm -f "$vol" >/dev/null 2>&1 || true

  echo "==> loading dataset (public Go API: Tx.AddNodeWithLabels + AddEdgeBatch + indexes)"
  local t0 t1
  t0=$(now_ms)
  compose run --rm --entrypoint /usr/local/bin/loader goraphdb -data /data -dataset /dataset \
    | tee "$OUT"/load-goraphdb.txt
  t1=$(now_ms)
  echo "{\"wall_ms\": $((t1 - t0))}" >> "$OUT"/load-goraphdb.txt

  echo "==> starting goraphdb"
  compose up -d "$svc"
  wait_http http://127.0.0.1:7474/api/health 120 || exit 1
  capture_resources "$svc" /data "$vol"

  echo "==> running benchmark"
  "$BENCH" -backend goraphdb -out "$OUT"/goraphdb.json \
    -warmup "$WARMUP" -duration "$DURATION" -concurrency "$CONCURRENCY" -keys "$KEYS"
  capture_resources "$svc" /data "$vol" post-bench

  compose stop "$svc" >/dev/null 2>&1 || true
  compose rm -sf "$svc" >/dev/null 2>&1 || true
  docker volume rm -f "$vol" >/dev/null 2>&1 || true
}

run_neo4j() {
  local svc=neo4j vol=graphbench_neo4j_data
  echo
  echo "################ neo4j ################"
  compose rm -sf "$svc" >/dev/null 2>&1 || true
  docker volume rm -f "$vol" >/dev/null 2>&1 || true

  echo "==> bulk import (neo4j-admin database import full)"
  local t0 t1
  t0=$(now_ms)
  compose run --rm --entrypoint /var/lib/neo4j/bin/neo4j-admin neo4j \
    database import full --overwrite-destination=true \
    --nodes=/dataset/neo4j/persons.csv \
    --nodes=/dataset/neo4j/movies.csv \
    --relationships=/dataset/neo4j/follows.csv \
    --relationships=/dataset/neo4j/acted.csv 2>&1 | tee "$OUT"/load-neo4j.txt
  t1=$(now_ms)
  echo "import_wall_ms=$((t1 - t0))" | tee -a "$OUT"/load-neo4j.txt

  echo "==> starting neo4j"
  compose up -d "$svc"
  wait_neo4j || exit 1

  echo "==> creating constraint + index (online, awaited)"
  t0=$(now_ms)
  "$BENCH" -backend neo4j -url bolt://127.0.0.1:7476 -setup
  t1=$(now_ms)
  echo "setup_indexes_wall_ms=$((t1 - t0))" | tee -a "$OUT"/load-neo4j.txt

  capture_resources "$svc" /data "$vol"

  echo "==> running benchmark"
  "$BENCH" -backend neo4j -url bolt://127.0.0.1:7476 -out "$OUT"/neo4j.json \
    -warmup "$WARMUP" -duration "$DURATION" -concurrency "$CONCURRENCY" -keys "$KEYS"
  capture_resources "$svc" /data "$vol" post-bench

  compose stop "$svc" >/dev/null 2>&1 || true
  compose rm -sf "$svc" >/dev/null 2>&1 || true
  docker volume rm -f "$vol" >/dev/null 2>&1 || true
}

run_age() {
  local svc=age vol=graphbench_age_data
  echo
  echo "################ apache age ################"
  compose rm -sf "$svc" >/dev/null 2>&1 || true
  docker volume rm -f "$vol" >/dev/null 2>&1 || true

  echo "==> starting postgres + age"
  compose up -d "$svc"
  wait_age || exit 1

  echo "==> loading dataset (PostgreSQL COPY + index creation)"
  local t0 t1
  t0=$(now_ms)
  "$(pwd)/bin/age-loader" -dsn "postgres://bench:bench@localhost:5455/bench?sslmode=disable" \
    -dataset "$DATASET" | tee "$OUT"/load-age.txt
  t1=$(now_ms)
  echo "{\"wall_ms\": $((t1 - t0))}" >> "$OUT"/load-age.txt

  capture_resources "$svc" /var/lib/postgresql/data "$vol"

  echo "==> running benchmark"
  "$BENCH" -backend age -out "$OUT"/age.json \
    -warmup "$WARMUP" -duration "$DURATION" -concurrency "$CONCURRENCY" -keys "$KEYS"
  capture_resources "$svc" /var/lib/postgresql/data "$vol" post-bench

  compose stop "$svc" >/dev/null 2>&1 || true
  compose rm -sf "$svc" >/dev/null 2>&1 || true
  docker volume rm -f "$vol" >/dev/null 2>&1 || true
}

# rounds <backend>...: run each backend ROUNDS times, alternating backends so
# that slow drift of the host affects all of them.
rounds() {
  if [ "$ROUNDS" -le 1 ]; then
    for b in "$@"; do "run_$b"; done
    return
  fi
  local n b
  for n in $(seq "$ROUNDS"); do
    OUT="$RESULTS/round-$n"
    mkdir -p "$OUT"
    for b in "$@"; do "run_$b"; done
  done
  for b in "$@"; do
    "$BENCH" -aggregate -out "$RESULTS/$b.json" "$RESULTS"/round-*/"$b.json"
  done
}

target=${1:-all}
case "$target" in
  build) build ;;
  gen) gen ;;
  goraphdb|neo4j|age) build; rounds "$target" ;;
  all) build; gen; rounds goraphdb neo4j age ;;
  *) echo "usage: $0 [all|build|gen|goraphdb|neo4j|age]" >&2; exit 2 ;;
esac
