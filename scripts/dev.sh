#!/usr/bin/env bash
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
if [[ ! -e .dev ]]; then
    mkdir .dev
    scripts/dev-certs.sh .dev/tls n1 n2 n3
    openssl rand -hex 32 > .dev/token
    openssl rand -hex 32 > .dev/sql-password
    openssl rand -hex 32 > .dev/root-password
    printf '{"v1":"%s"}\n' "$(openssl rand -hex 32)" > .dev/keys
    printf 'raftify:%s@tcp(db:3306)/raftify\n' "$(cat .dev/sql-password)" > .dev/dsn
fi
for item in token sql-password root-password keys dsn tls/{core,n1,n2,n3}/cert.pem; do
    [[ -s .dev/$item ]] || { echo "Incomplete development secrets" >&2; exit 1; }
done
mvn -q -f Node/pom.xml package
(cd core && CGO_ENABLED=0 GOOS=linux GOARCH="${GOARCH:-$(go env GOARCH)}" go build -trimpath -o ../.dev/core ./cmd)
