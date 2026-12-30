#!/usr/bin/env bash
# Run against the Nix-built image. All data stays in a disposable container.
set -euo pipefail
image=${1:?Usage: test-init.sh IMAGE}
entrypoint=$(docker image inspect --format '{{index .Config.Entrypoint 0}}' "$image")
for db in init_test postgres; do
  docker run --rm -i --network none --entrypoint /bin/bash -e POSTGRES_DB="$db" \
    "$image" -seu -- "$entrypoint" <<'TEST'
entrypoint=$1
cd "$PGDATA"
boot() {
  "$entrypoint" -c config_file=/etc/postgresql/postgresql.conf -c unix_socket_directories="$PGHOST" &
  pid=$!
  for _ in {1..200}; do
    if [ -s PG_VERSION ] && pg_isready -q -U "$POSTGRES_USER" -d "$POSTGRES_DB"; then
      return
    fi
    kill -0 "$pid"
    sleep 0.1
  done
  echo 'Database did not start' >&2
  exit 1
}
stop() {
  kill -INT "$pid"
  wait "$pid"
}
sql() {
  psql -XAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "$1"
}

# An interrupted older init left a non-empty directory and unrelated files.
mkdir base lost+found
touch base/old lost+found/keep keep
boot
sql 'SELECT 1 FROM objects LIMIT 1; CREATE TABLE sentinel AS SELECT 42 AS value'
stop
test -f .incomplete.*/base/old

# Resume a staged move with some entries already placed and a collision left.
mkdir .init
mv PG_VERSION base .init/
touch .init/.ready
mkdir base
touch base/stale
boot
test "$(sql 'SELECT value FROM sentinel')" = 42
stop
test -f .incomplete.*/base/stale
test ! -e .init
test -f lost+found/keep
test -f keep

# A normal restart must not treat an unrelated .init as staging data.
mkdir .init
touch .init/keep
boot
test "$(sql 'SELECT value FROM sentinel')" = 42
stop
test -f .init/keep
TEST
done
