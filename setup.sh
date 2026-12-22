#!/usr/bin/env bash
# Install an immutable release. Configuration, data and service activation are separate.
set -euo pipefail
cd "$(dirname "$0")"
root=${DESTDIR:-}
version=${1:?supply a new release name}
[[ $version =~ ^[a-zA-Z0-9][a-zA-Z0-9._-]*$ && $version != current ]] || exit 1
base="$root/opt/raftify"
units="$root/etc/systemd/system"
[[ -s core/raftify && -s Node/target/service-node.jar ]] || { echo "Build both artifacts first" >&2; exit 1; }
[[ ! -e $base/$version && ! -L $base/$version ]] || exit 1
for unit in deploy/*.service; do
    dst="$units/${unit##*/}"
    if [[ -e $dst || -L $dst ]]; then
        cmp -s "$unit" "$dst" || { echo "Existing unit differs, back up and reconcile it first" >&2; exit 1; }
    fi
done
mkdir -p "$base" "$units"
mkdir "$base/$version"
install -m 0755 core/raftify "$base/$version/core"
install -m 0644 Node/target/service-node.jar "$base/$version/node.jar"
for unit in deploy/*.service; do
    [[ -e $units/${unit##*/} ]] || install -m 0644 "$unit" "$units/"
done
if [[ ! -e $base/current && ! -L $base/current ]]; then ln -s "$version" "$base/current"; fi
if [[ -z $root ]]; then systemctl daemon-reload; fi
