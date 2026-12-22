#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
DESTDIR=$(mktemp -d)
export DESTDIR
trap 'rm -rf -- "$DESTDIR"' EXIT
mkdir -p "$DESTDIR/var/lib/raftify-n1"
touch "$DESTDIR/var/lib/raftify-n1/state"
./setup.sh v1
./setup.sh v2
if ./setup.sh v1 || ./delete.sh v1 --confirm || ./delete.sh v2; then exit 1; fi
./delete.sh v2 --confirm
test -x "$DESTDIR/opt/raftify/current/core"
test -f "$DESTDIR/var/lib/raftify-n1/state"
