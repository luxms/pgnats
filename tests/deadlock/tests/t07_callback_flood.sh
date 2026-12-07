#!/usr/bin/env bash
# t07_callback_flood.sh — bounded memory + control processing resumes.
#
# Findings C/J: the callback mpsc is unbounded (memory growth), and a callback
# flood delays control messages (subscribe/unsubscribe/config) because both
# travel on the same FIFO channel. The fix bounds the callback lane and serves
# control before a bounded callback batch.
#
# Deterministic: publish a large burst to a slow callback, then subscribe a new
# subject and require it to be *installed* (worker-side) within a deadline.
#
# Pre-fix v2.1.0: the control subscribe is processed only after the whole
#                  callback backlog (FIFO) — it misses the deadline.
# Fixed branch:  control is served before callbacks; installed promptly.

set -uo pipefail
source "$(dirname "$0")/../lib.sh"
TEST_NAME="t07_callback_flood"

FLOOD="${FLOOD:-2000}"
DEADLINE="${DEADLINE:-15}"

start_cluster
trap 'stop_cluster' EXIT
setup_extension

psql_run <<'SQL' >/dev/null
CREATE OR REPLACE FUNCTION public.slow_cb(bytea) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_sleep(0.01);
END $$;
SQL
sleep 2

psql_run -c "SELECT nats_subscribe('flood.sub', 'slow_cb(bytea)'::regprocedure::oid);" >/dev/null
wait_for_subscription 'flood.sub' 15 \
    || { dump_wait_events; finish FAIL "subscription flood.sub never installed"; }

WORKER_PID="$(psql_q -c "SELECT pid FROM pg_stat_activity WHERE backend_type LIKE 'pgnats_bgw_subscriber_%' ORDER BY pid LIMIT 1;")"
rss_before="$(awk '/VmRSS/{print $2}' "/proc/$WORKER_PID/status" 2>/dev/null || echo 0)"
log "worker $WORKER_PID RSS before flood: ${rss_before} kB"

# Burst publish; the worker processes callbacks at ~100/s (pg_sleep 10ms).
psql_run -c "SELECT nats_publish_text('flood.sub', i::text) FROM generate_series(1, $FLOOD) AS i;" >/dev/null &
FLOOD_PID=$!

# Issue a control subscribe immediately; it must be *installed* within the
# deadline (worker-side observable, not just the enqueue returning).
psql_run -c "SELECT nats_subscribe('control.sub', 'pg_catalog.md5(bytea)'::regprocedure::oid);" >/dev/null

installed=""
local_deadline=$(( $(date +%s) + DEADLINE ))
while [ "$(date +%s)" -lt "$local_deadline" ]; do
    installed="$(psql_q -c "SELECT count(*) FROM pgnats.subscriptions WHERE subject = 'control.sub';")"
    if [ "${installed:-0}" -gt 0 ]; then break; fi
    sleep 0.3
done

wait "$FLOOD_PID" 2>/dev/null || true
sleep 1
rss_after="$(awk '/VmRSS/{print $2}' "/proc/$WORKER_PID/status" 2>/dev/null || echo 0)"
log "worker RSS after flood: ${rss_after} kB"

if [ "${installed:-0}" -gt 0 ]; then
    finish PASS "control subscribe installed within ${DEADLINE}s under $FLOOD-callback flood (RSS ${rss_before}->${rss_after} kB)"
else
    dump_wait_events
    finish HANG "control subscribe not installed within ${DEADLINE}s (control starved by callback flood)"
fi
