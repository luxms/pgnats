#!/usr/bin/env bash
# t06_worker_kill_reconnect.sh — worker kill + config-change recovery.
#
# Finding I: a detached/terminated worker (here SIGKILL'd mid-callback, while
# the launcher may be flush-waiting on it) must not wedge the launcher, and a
# subsequent config change (ALTER SERVER) must reconnect / restart a worker.
#
# Pre-fix v2.1.0: recorded empirically (may recover or stall depending on
#                  shm_mq detach handling).
# Fixed branch:  launcher releases the bus lock promptly on detach; ALTER
#                SERVER restarts a worker; publish works again.

set -uo pipefail
source "$(dirname "$0")/../lib.sh"
TEST_NAME="t06_worker_kill_reconnect"

DEADLINE=20

start_cluster
trap 'stop_cluster' EXIT
setup_extension

psql_run <<'SQL' >/dev/null
CREATE TABLE public.received (id bigserial PRIMARY KEY, payload bytea);
CREATE OR REPLACE FUNCTION public.slow(bytea) RETURNS text LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_advisory_lock(4242);
  PERFORM pg_advisory_unlock(4242);
  RETURN 's';
END $$;
CREATE OR REPLACE FUNCTION public.echo_cb(bytea) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO public.received (payload) VALUES ($1);
END $$;
SQL
sleep 2

psql_run -c "SELECT nats_subscribe('slow.sub', 'slow(bytea)'::regprocedure::oid);" >/dev/null
wait_for_subscription 'slow.sub' 15 \
    || { dump_wait_events; finish FAIL "subscription slow.sub never installed"; }

# Wedge the worker and force the launcher into a flush-wait on it.
start_barrier_locker LOCKER_PID
sleep 1
trigger_callback_blocking 'slow.sub' 25 \
    || { dump_wait_events; finish FAIL "worker never blocked on the barrier"; }
psql_run -c "SELECT nats_subscribe('slow.mid', 'pg_catalog.md5(bytea)'::regprocedure::oid);" >/dev/null
wait_for_wait_event 'pgnats_bgw_launcher%' 'MessageQueueSend' 15 \
    || { dump_wait_events; finish FAIL "launcher never flush-waited"; }
log "worker wedged; launcher flush-waiting on it"

# Kill the worker hard.
WORKER_PID="$(psql_q -c "SELECT pid FROM pg_stat_activity WHERE backend_type LIKE 'pgnats_bgw_subscriber_%' ORDER BY pid LIMIT 1;")"
if [ -z "$WORKER_PID" ]; then
    finish ERROR "could not find worker pid"
fi
log "SIGKILL worker pid $WORKER_PID"
kill -9 "$WORKER_PID" 2>/dev/null || true

# Release the barrier (its locker is unaffected by the worker's death).
release_barrier
wait "$LOCKER_PID" 2>/dev/null || true

# Recovery invariant 1: the launcher must release the bus lock promptly, so a
# fresh subscribe completes within the deadline.
rc="$(psql_watch 10 postgres \
    "SELECT nats_subscribe('recov.a', 'pg_catalog.md5(bytea)'::regprocedure::oid);")"
rc="${rc##*$'\n'}"
if [ "$rc" = "124" ]; then
    dump_wait_events
    finish HANG "launcher did not recover after worker kill (bus lock still held)"
fi
log "launcher recovered after worker kill (subscribe completed)"

# Recovery invariant 2: a config change restarts a worker (a NEW pid).
psql_run -c "ALTER SERVER nats_srv OPTIONS (SET port '$NATS_PORT');" >/dev/null
local_deadline=$(( $(date +%s) + 20 ))
NEW_PID=""
while [ "$(date +%s)" -lt "$local_deadline" ]; do
    NEW_PID="$(psql_q -c "SELECT pid FROM pg_stat_activity WHERE backend_type LIKE 'pgnats_bgw_subscriber_%' AND pid <> $WORKER_PID ORDER BY pid LIMIT 1;")"
    if [ -n "$NEW_PID" ]; then break; fi
    sleep 0.3
done
if [ -z "$NEW_PID" ]; then
    dump_wait_events
    finish FAIL "new worker never started after ALTER SERVER"
fi
log "new worker started after config change (pid $NEW_PID)"

# Recovery invariant 3: the new worker actually delivers a callback.
psql_run -c "SELECT nats_subscribe('recov.b', 'echo_cb(bytea)'::regprocedure::oid);" >/dev/null
wait_for_subscription 'recov.b' 15 \
    || { dump_wait_events; finish FAIL "recov.b never installed on the new worker"; }
psql_run -c "SELECT nats_publish_text('recov.b', 'hello');" >/dev/null
local_deadline=$(( $(date +%s) + DEADLINE ))
got=""
while [ "$(date +%s)" -lt "$local_deadline" ]; do
    got="$(psql_q -c "SELECT encode(payload, 'escape') FROM public.received ORDER BY id DESC LIMIT 1;")"
    if [ "$got" = "hello" ]; then break; fi
    sleep 0.3
done
if [ "$got" = "hello" ]; then
    finish PASS "worker kill + config-change recovery: launcher released the lock, worker restarted, callbacks flow"
else
    finish FAIL "new worker did not deliver the callback (last payload: $got)"
fi
