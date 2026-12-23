#!/usr/bin/env bash
# The API tests need JetStream; each job owns its broker and storage.
set -euo pipefail

mkdir -p artifacts
nats_dir=$(mktemp -d)
nats_pid=''
cleanup() {
    if [[ -n "$nats_pid" ]]; then
        kill "$nats_pid" 2>/dev/null || true
        wait "$nats_pid" 2>/dev/null || true
    fi
    rm -rf "$nats_dir"
}
trap cleanup EXIT

nats-server -a 127.0.0.1 -p 4222 -js -sd "$nats_dir" >artifacts/nats.log 2>&1 &
nats_pid=$!
ready=0
for _ in $(seq 1 100); do
    if ! kill -0 "$nats_pid" 2>/dev/null; then
        echo 'Test NATS process exited before readiness' >&2
        exit 1
    fi
    if grep -q 'Server is ready' artifacts/nats.log; then
        ready=1
        break
    fi
    sleep 0.1
done
if [[ "$ready" != 1 ]]; then
    echo 'Test NATS process did not become ready' >&2
    exit 1
fi

timeout 20m cargo pgrx test "pg${PGVER:?}" --no-default-features \
    --features "pg$PGVER,kv,object_store,sub,launcher-fix" --cargo=--locked
