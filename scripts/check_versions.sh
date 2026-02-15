#!/usr/bin/env bash
# Run the live corpus against fresh Flink clusters, one version at a time.
#
# Usage: scripts/check_versions.sh 1.20.5 2.3.0
set -u
cd "$(dirname "$0")/.."
PY=${PYTHON:-.venv/bin/python}
COMPOSE="docker compose -p sqlglot-flink-check -f tests/docker-compose.yml"
status=0

for version in "$@"; do
  echo "=== Flink ${version}"
  FLINK_VERSION="$version" $COMPOSE up -d --quiet-pull >/dev/null 2>&1
  for _ in $(seq 1 60); do
    if curl -sf http://127.0.0.1:8083/v1/info >/dev/null &&
       curl -sf http://127.0.0.1:8081/taskmanagers | grep -q '"id"'; then
      break
    fi
    sleep 2
  done
  "$PY" scripts/live_check.py --gateway http://127.0.0.1:8083 || status=1
  $COMPOSE down >/dev/null 2>&1
done
exit $status
