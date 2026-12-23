#!/usr/bin/env bash
# Runs the gorm suite against Postgres and the redis suite against Redis, each in a throwaway
# Docker container on a spare port. The containers go away when the script exits.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
pg_port=${PG_PORT:-55432}
redis_port=${REDIS_PORT:-56379}
pg=$(docker run -d --rm -e POSTGRES_PASSWORD=eventkit -e POSTGRES_DB=eventkit -p "$pg_port:5432" postgres:17-alpine)
rd=$(docker run -d --rm -p "$redis_port:6379" redis:7-alpine)
trap 'docker stop "$pg" "$rd" >/dev/null' EXIT
for _ in $(seq 1 30); do
  docker exec "$pg" pg_isready -U postgres >/dev/null 2>&1 && break
  sleep 1
done
export EVENTKIT_TEST_PG_DSN="host=localhost port=$pg_port user=postgres password=eventkit dbname=eventkit sslmode=disable"
export EVENTKIT_TEST_REDIS_ADDR="localhost:$redis_port"
# -v shows the postgres subtests ran: with no DSN the suite runs SQLite alone and still passes.
[ ! -d gorm ] || (cd gorm && go test -count=1 -v ./... | grep -E -- '--- [A-Z]+: TestLog/[a-z]+ |^ok|FAIL')
[ ! -d redis ] || (cd redis && go test -count=1 ./...)
