#!/usr/bin/env bash
# Retire one inactive release only. Never remove state, secrets or units.
set -euo pipefail
root=${DESTDIR:-}
base="$root/opt/raftify"
version=${1:?supply an inactive release}
[[ $version =~ ^[a-zA-Z0-9][a-zA-Z0-9._-]*$ && $version != current && ${2:-} == --confirm ]] || exit 1
release="$base/$version"
[[ -d $release && ! -L $release && ! $release -ef $base/current ]] || exit 1
rm -- "$release/core" "$release/node.jar"
rmdir "$release"
