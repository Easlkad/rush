#!/usr/bin/env bash
# Runs rush locally, whole: three ledger nodes, each under its own
# supervisor (quorum supervise, from ../quorum), settle on :8089 with its
# panel (its bank and webhook receiver on :8092 and :8093, off their
# defaults, which are rush's), rush-load on :8091 and rush with its panel
# on http://localhost:8090.
# The ledger is shared by settle and rush, as in the showcase. Both dev
# databases must be up (docker compose up -d here and in ../settle).
# Ctrl-C stops everything.
#
#   scripts/dev.sh [data-dir]
set -euo pipefail
cd "$(dirname "$0")/.."
data=${1:-$(mktemp -d)}
bin=$data/bin
mkdir -p "$bin"
exe=""
case "$(go env GOOS)" in windows) exe=.exe ;; esac
(cd ../quorum && go build -o "$bin/quorum$exe" ./cmd/quorum)
(cd ../settle && go build -o "$bin/settle$exe" ./cmd/settle)
go build -o "$bin/rush$exe" ./cmd/rush
go build -o "$bin/rush-load$exe" ./cmd/rush-load

key=settle_platform_0123456789abcdef0123456789abcdef
export QUORUM_TOKEN=dev-token SETTLE_LEDGER_TOKEN=dev-token RUSH_LEDGER_TOKEN=dev-token
export SETTLE_PLATFORM_KEY_RUSH=$key RUSH_SETTLE_KEY=$key
export RUSH_TICKET_SECRET=dev-ticket-secret-dev-ticket-secret RUSH_LOAD_TOKEN=dev-load-token
peers="1=http://127.0.0.1:7301,2=http://127.0.0.1:7302,3=http://127.0.0.1:7303"
admins="1=http://127.0.0.1:7401,2=http://127.0.0.1:7402,3=http://127.0.0.1:7403"
pids=()
cleanup() {
  kill "${pids[@]}" 2>/dev/null || true
  # A killed supervisor leaves its node running on Windows.
  if [ -n "$exe" ]; then taskkill //F //IM "quorum$exe" >/dev/null 2>&1 || true; fi
}
trap cleanup EXIT INT TERM
for id in 1 2 3; do
  "$bin/quorum$exe" supervise -admin "127.0.0.1:740$id" -kill-delay 6s -- \
    -id "$id" -peers "$peers" -listen "127.0.0.1:730$id" -data "$data/node$id" -service ledger >"$data/node$id.log" 2>&1 &
  pids+=($!)
done
DATABASE_URL=${SETTLE_DATABASE_URL:-postgres://settle:settle@127.0.0.1:55435/settle?sslmode=disable} \
  "$bin/settle$exe" -addr 127.0.0.1:8089 -bank-addr 127.0.0.1:8092 -hooks-addr 127.0.0.1:8093 -ledger "$peers" -ledger-admin "$admins" \
  -platform rush=http://127.0.0.1:8090/hooks/settle -platform-sessions 3 2>"$data/settle.log" &
pids+=($!)
"$bin/rush-load$exe" -serve 127.0.0.1:8091 -url http://127.0.0.1:8090 2>"$data/rush-load.log" &
pids+=($!)
DATABASE_URL=${DATABASE_URL:-postgres://rush:rush@127.0.0.1:55436/rush?sslmode=disable} \
  "$bin/rush$exe" -addr 127.0.0.1:8090 -ledger "$peers" -ledger-admin "$admins" -settle http://127.0.0.1:8089 \
  -load http://127.0.0.1:8091 -fault-cooldown "${FAULT_COOLDOWN:-30s}" -webhook-break "${WEBHOOK_BREAK:-30s}" \
  -webhook-cooldown "${WEBHOOK_COOLDOWN:-30s}" -cooldown "${SALE_COOLDOWN:-60s}" -load-buyers "${BUYERS:-2000}" \
  ${RUSH_FLAGS:-} 2>"$data/rush.log" &
pids+=($!)
echo "rush on http://localhost:8090, settle on http://localhost:8089, logs in $data"
wait
