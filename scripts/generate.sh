#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export PATH="$(go env GOPATH)/bin:$PATH"
[[ $(protoc --version) == 'libprotoc 36.1' ]] || exit 1
[[ $(protoc-gen-go --version) == 'protoc-gen-go v1.36.6' ]] || exit 1
[[ $(protoc-gen-go-grpc --version) == 'protoc-gen-go-grpc 1.5.1' ]] || exit 1
protoc -I proto --go_out=core --go_opt=module=CoreBasedGoLang \
  --go-grpc_out=core --go-grpc_opt=module=CoreBasedGoLang proto/raft.proto
mvn -q -f Node/pom.xml generate-sources
