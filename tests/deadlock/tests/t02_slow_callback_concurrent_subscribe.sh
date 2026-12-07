#!/usr/bin/env bash
# t02_slow_callback_concurrent_subscribe.sh — transient cluster-wide stall.
#
# Finding B: a slow callback makes every subscription call stall for the
# callback's duration because the launcher holds LAUNCHER_MESSAGE_BUS across
# the flush-wait. Deterministic: the callback waits on a pg_advisory_lock
# barrier (not pg_sleep); a concurrent subscribe must return within a deadline
# even though the callback has not finished.
#
# Pre-fix v2.1.0: the concurrent subscribe stalls until the callback returns.
# Fixed branch:  the concurrent subscribe returns within the deadline.

set -uo pipefail
source "$(dirname "$0")/../lib.sh"
TEST_NAME="t02_slow_callback_concurrent_subscribe"

DEADLINE=5

start_cluster
trap 'stop_cluster' EXIT
setup_extension

psql_run <<'SQL' >/dev/null
CREATE OR REPLACE FUNCTION public.slow(bytea) RETURNS text LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_advisory_lock(4242);
  PERFORM pg_advisory_unlock(4242);
  RETURN 's';
END $$;
SQL

sleep 2

psql_run -c "SELECT nats_subscribe('slow.sub', 'slow(bytea)'::regprocedure::oid);" >/dev/null
wait_for_subscription 'slow.sub' 15 \
    || { dump_wait_events; finish FAIL "subscription slow.sub never installed"; }

start_barrier_locker LOCKER_PID
sleep 1
trigger_callback_blocking 'slow.sub' 25 \
    || { dump_wait_events; finish FAIL "worker never blocked on the barrier"; }
log "worker busy in slow callback (barrier held)"

# Make the launcher flush-wait on the busy worker, holding the bus lock.
psql_run -c "SELECT nats_subscribe('slow.mid', 'pg_catalog.md5(bytea)'::regprocedure::oid);" >/dev/null
wait_for_wait_event 'pgnats_bgw_launcher%' 'MessageQueueSend' 15 \
    || { dump_wait_events; finish FAIL "launcher never flush-waited"; }
log "launcher flush-waiting on the busy worker"

# The invariant: a concurrent subscribe on another subject returns within the
# deadline, even though the callback is still blocked on the barrier.
rc="$(psql_watch "$DEADLINE" postgres \
    "SELECT nats_subscribe('slow.concurrent', 'pg_catalog.md5(bytea)'::regprocedure::oid);")"
rc="${rc##*$'\n'}"

# Clean up the barrier so the worker can drain before teardown.
release_barrier
wait "$LOCKER_PID" 2>/dev/null || true

if [ "$rc" = "124" ]; then
    finish HANG "concurrent subscribe stalled past ${DEADLINE}s (transient stall reproduced)"
elif [ "$rc" = "0" ]; then
    finish PASS "concurrent subscribe returned within ${DEADLINE}s while callback still blocked"
else
    finish BOUNDED_ERROR "concurrent subscribe returned rc=$rc within ${DEADLINE}s"
fi
