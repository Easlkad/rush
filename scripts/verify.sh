#!/usr/bin/env bash
# gofmt + vet + race tests against real Postgres, inside a Go container (WSL
# Docker): Windows has no 64-bit gcc for the race detector.
set -euo pipefail
cd "$(dirname "$0")/.."

docker compose up -d --wait
# quorum, relay and conveyor are local replaces, so their trees are mounted
# too; so is settle, which the tests build and run, with its own replaces.
docker run --rm --network host \
  -v "$PWD:/src/rush" \
  -v "$PWD/../quorum:/src/quorum:ro" \
  -v "$PWD/../relay:/src/relay:ro" \
  -v "$PWD/../conveyor:/src/conveyor:ro" \
  -v "$PWD/../throttle:/src/throttle:ro" \
  -v "$PWD/../settle:/src/settle:ro" \
  -v rush_go_mod:/go/pkg/mod \
  -v rush_go_build:/root/.cache/go-build \
  -w /src/rush \
  -e "DATABASE_URL=postgres://rush:rush@127.0.0.1:${RUSH_POSTGRES_PORT:-55436}/rush?sslmode=disable" \
  -e CGO_ENABLED=1 -e GOFLAGS=-buildvcs=false -e "COUNT=${COUNT:-1}" -e "PKGS=${PKGS:-./...}" \
  golang:1.27.2 \
  bash -c 'go version && f=$(gofmt -l .) && { [ -z "$f" ] || { echo "gofmt: $f"; exit 1; }; } && go vet ./... && go test -race -count=${COUNT:-1} $PKGS'
