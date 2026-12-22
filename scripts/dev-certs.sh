#!/usr/bin/env bash
# Disposable identities for private development networks only.
set -euo pipefail
umask 077
dir=${1:?new directory required}
shift
mkdir "$dir"
cd "$dir"
openssl req -new -x509 -newkey rsa:2048 -nodes -days 7 -subj /CN=raftify-dev \
    -keyout ca.key -out ca.pem 2>/dev/null
for id in core "$@"; do
    [[ "$id" =~ ^[a-z][a-z0-9-]*$ ]] || exit 1
    mkdir "$id"
    cp ca.pem "$id/"
    openssl req -new -newkey rsa:2048 -nodes -subj "/CN=$id" \
        -keyout "$id/key.pem" -out request.csr 2>/dev/null
    printf 'subjectAltName=DNS:%s\nextendedKeyUsage=serverAuth,clientAuth\n' "$id" > extensions
    openssl x509 -req -in request.csr -CA ca.pem -CAkey ca.key -CAcreateserial \
        -days 5 -extfile extensions -out "$id/cert.pem"
done
