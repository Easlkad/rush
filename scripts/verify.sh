#!/usr/bin/env bash
# gofmt + vet + race tests inside a Go container (WSL Docker): Windows has no
# 64-bit gcc for the race detector.
set -euo pipefail
cd "$(dirname "$0")/.."

# quorum is a local replace, so its tree is mounted too.
docker run --rm \
  -v "$PWD:/src/rush" \
  -v "$PWD/../quorum:/src/quorum:ro" \
  -v rush_go_mod:/go/pkg/mod \
  -v rush_go_build:/root/.cache/go-build \
  -w /src/rush \
  -e CGO_ENABLED=1 -e GOFLAGS=-buildvcs=false -e "COUNT=${COUNT:-1}" \
  golang:1.27.2 \
  bash -c 'go version && f=$(gofmt -l .) && { [ -z "$f" ] || { echo "gofmt: $f"; exit 1; }; } && go vet ./... && go test -race -count=${COUNT:-1} ./...'
