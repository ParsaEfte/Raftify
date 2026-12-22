#!/usr/bin/env bash
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
root=$(mktemp -d /tmp/raftify-test.XXXXXXXX)
cleanup() {
    if [[ -n ${dbpid:-} ]]; then
        kill "$dbpid" 2>/dev/null || true
        wait "$dbpid" || true
    fi
    rm -rf -- "$root"
}
trap cleanup EXIT
mysqld --no-defaults --initialize-insecure --datadir="$root/db" --log-error="$root/init.log" || { tail "$root/init.log"; exit 1; }
mysqld --no-defaults --datadir="$root/db" --socket="$root/sql.sock" --pid-file="$root/mysql.pid" \
    --skip-networking --mysqlx=OFF --log-error="$root/mysql.log" &
dbpid=$!
for i in {1..100}; do
    if mysqladmin --no-defaults -uroot --socket="$root/sql.sock" ping >/dev/null 2>&1; then break; fi
    sleep 0.2
done
mysql --no-defaults -uroot --socket="$root/sql.sock" -e 'CREATE DATABASE raftify' || { tail "$root/mysql.log"; exit 1; }
cd core
go build -o "$root/core" ./cmd
RAFTIFY_TEST_ROOT="$root" go test -race -count=1 -tags integration -run '^TestWorkflow$' -timeout 4m -v ./cmd
