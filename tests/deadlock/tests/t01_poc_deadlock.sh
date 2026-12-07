#!/usr/bin/env bash
# t01_poc_deadlock.sh — the original PoC, made deterministic.
#
# Finding A (permanent 3-way deadlock): the launcher holds
# LAUNCHER_MESSAGE_BUS across a blocking shm_mq_send(force_flush=true) to the
# worker; a reentrant nats_subscribe inside the callback blocks on the same
# lock. Deterministic barrier: the callback waits on a pg_advisory_lock the
# driver holds; no pg_sleep.
#
# Pre-fix v2.1.0: the final subscribe HANGs (watchdog fires).
# Fixed branch:  the final subscribe completes (or returns a bounded error).

set -uo pipefail
source "$(dirname "$0")/../lib.sh"
TEST_NAME="t01_poc_deadlock"

start_cluster
trap 'stop_cluster' EXIT

setup_extension

# Callback: wait on the advisory-lock barrier, then reentrantly subscribe.
psql_run <<'SQL' >/dev/null
CREATE OR REPLACE FUNCTION public.perm(bytea) RETURNS text LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_advisory_lock(4242);
  PERFORM pg_advisory_unlock(4242);
  PERFORM nats_subscribe('perm.inner', 'pg_catalog.md5(bytea)'::regprocedure::oid);
  RETURN 'p';
END $$;
SQL

# Give the launcher a beat to register the worker after CREATE SERVER.
sleep 2

# 1. Install the outer subscription.
psql_run -c "SELECT nats_subscribe('perm.sub', 'perm(bytea)'::regprocedure::oid);" >/dev/null
wait_for_subscription 'perm.sub' 15 \
    || { dump_wait_events; finish FAIL "subscription perm.sub never installed"; }

# 2. Hold the barrier; then trigger the callback so the worker blocks on it.
start_barrier_locker LOCKER_PID
sleep 1
trigger_callback_blocking 'perm.sub' 25 \
    || { dump_wait_events; finish FAIL "worker did not block on the advisory barrier"; }
log "worker is blocked on the advisory barrier (deterministic)"

# 4. Subscribe to a second subject. The launcher drains it and flush-waits on
#    the (busy) worker, holding LAUNCHER_MESSAGE_BUS.
psql_run -c "SELECT nats_subscribe('perm.mid', 'pg_catalog.md5(bytea)'::regprocedure::oid);" >/dev/null

if ! wait_for_wait_event 'pgnats_bgw_launcher%' 'MessageQueueSend' 15; then
    log "launcher never entered MessageQueueSend; wait events:"
    dump_wait_events
    finish FAIL "launcher did not enter the flush-wait state"
fi
log "launcher is flush-waiting on the busy worker (holding the bus lock)"

# 5. Release the barrier: the callback proceeds and its reentrant subscribe
#    blocks on LAUNCHER_MESSAGE_BUS, held by the launcher.
release_barrier

if ! wait_for_wait_event 'pgnats_bgw_subscriber%' 'pgnats_launcher_message_bus' 15; then
    log "worker never entered pgnats_launcher_message_bus; wait events:"
    dump_wait_events
    finish FAIL "worker did not block on the bus lock (deadlock not reproduced)"
fi
log "worker is blocked on pgnats_launcher_message_bus (deadlock cycle closed)"

# 6. The observable assertion: a third subscribe must complete (fixed) or hang
#    forever (pre-fix). Guarded by the external watchdog.
rc="$(psql_watch "$WATCHDOG_SECS" postgres \
    "SELECT nats_subscribe('perm.end', 'pg_catalog.md5(bytea)'::regprocedure::oid);")"
rc="${rc##*$'\n'}"

wait "$LOCKER_PID" 2>/dev/null || true

if [ "$rc" = "124" ]; then
    finish HANG "final subscribe never returned (watchdog fired) — deadlock reproduced"
elif [ "$rc" = "0" ]; then
    finish PASS "final subscribe completed within ${WATCHDOG_SECS}s"
else
    finish BOUNDED_ERROR "final subscribe returned rc=$rc (bounded error) within ${WATCHDOG_SECS}s"
fi
