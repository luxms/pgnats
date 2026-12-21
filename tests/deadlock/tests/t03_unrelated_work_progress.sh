#!/usr/bin/env bash
# t03_unrelated_work_progress.sh — cross-database fairness / head-of-line.
#
# LAUNCHER_MESSAGE_BUS is a single cluster-wide shared-memory lock, and the
# pre-fix launcher delivers control messages by blocking on the worker's
# shm_mq while holding that lock. Finding B: a wedged worker (or full mailbox)
# in one database therefore stalls control dispatch cluster-wide.
#
# Invariant (fixed, head-of-line fix): a control message for an unrelated
# database is still DISPATCHED — i.e. installed in that database's
# pgnats.subscriptions — within a deadline, even while another database's
# worker is blocked.
#
# Pre-fix v2.1.0: the second database's subscribe is never dispatched (bus
#                  lock held by the launcher blocked on DB1's worker).
# Fixed branch:  the second database's subscribe is dispatched promptly.

set -uo pipefail
source "$(dirname "$0")/../lib.sh"
TEST_NAME="t03_unrelated_work_progress"

DEADLINE=8
OTHER_DB="pgnats_other"

start_cluster
trap 'stop_cluster' EXIT

# Primary database: extension + server + slow callback.
setup_extension
psql_run <<'SQL' >/dev/null
CREATE OR REPLACE FUNCTION public.slow(bytea) RETURNS text LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_advisory_lock(4242);
  PERFORM pg_advisory_unlock(4242);
  RETURN 's';
END $$;
SQL

# Unrelated database: extension + its own server/worker.
createdb -h "$SOCKDIR" -p "$PGPORT" -U postgres "$OTHER_DB"
psql_db_q "$OTHER_DB" -c "CREATE EXTENSION pgnats;" >/dev/null \
    || finish ERROR "CREATE EXTENSION in $OTHER_DB failed"
psql_db_q "$OTHER_DB" -c "CREATE SERVER nats_srv FOREIGN DATA WRAPPER pgnats_fdw OPTIONS (host '$NATS_HOST', port '$NATS_PORT');" >/dev/null \
    || finish ERROR "CREATE SERVER in $OTHER_DB failed"

# Wait for both databases' workers, regardless of their startup order or
# worker numbering.
worker_deadline=$(( $(date +%s) + 20 ))
ready_databases="0"
while [ "$(date +%s)" -lt "$worker_deadline" ]; do
    ready_databases="$(psql_q -c "SELECT count(DISTINCT datname) FROM pg_stat_activity WHERE backend_type LIKE 'pgnats_bgw_subscriber_%' AND datname IN (current_database(), '$OTHER_DB');")"
    [ "${ready_databases:-0}" -eq 2 ] && break
    sleep 0.2
done
if [ "${ready_databases:-0}" -ne 2 ]; then
    dump_wait_events
    finish ERROR "both databases' workers did not start"
fi
# Confirm there are two running subscriber backends (one per database).
nsubs="$(psql_q -c "SELECT count(*) FROM pg_stat_activity WHERE backend_type LIKE 'pgnats_bgw_subscriber_%';")"
if [ "${nsubs:-0}" -lt 2 ]; then
    dump_wait_events
    finish ERROR "expected two subscriber workers, found ${nsubs:-0}"
fi
log "unrelated database '$OTHER_DB' has its own worker"

# Wedge the primary database's worker.
psql_run -c "SELECT nats_subscribe('slow.sub', 'slow(bytea)'::regprocedure::oid);" >/dev/null
wait_for_subscription 'slow.sub' 15 \
    || { dump_wait_events; finish FAIL "primary subscription slow.sub never installed"; }
start_barrier_locker LOCKER_PID
sleep 1
trigger_callback_blocking 'slow.sub' 25 \
    || { dump_wait_events; finish FAIL "primary worker never blocked on the barrier"; }

# On pre-fix the launcher flush-waits on the wedged worker, holding the bus
# lock; on fixed it fills DB1's mailbox nonblocking. Diagnostic, not assertion.
psql_run -c "SELECT nats_subscribe('slow.mid', 'pg_catalog.md5(bytea)'::regprocedure::oid);" >/dev/null
observe_wait_event 'pgnats_bgw_launcher%' 'MessageQueueSend' 5

# The invariant: the unrelated database's subscribe must be DISPATCHED within
# the deadline, i.e. installed in that database's catalog, not merely returned.
rc="$(psql_watch "$DEADLINE" "$OTHER_DB" \
    "SELECT nats_subscribe('other.sub', 'pg_catalog.md5(bytea)'::regprocedure::oid);")"
rc="${rc##*$'\n'}"

# Poll the OTHER database's catalog for the dispatched subscription.
installed=""
local_deadline=$(( $(date +%s) + DEADLINE ))
while [ "$(date +%s)" -lt "$local_deadline" ]; do
    installed="$(psql_db_q "$OTHER_DB" -c "SELECT count(*) FROM pgnats.subscriptions WHERE subject = 'other.sub';")"
    if [ "${installed:-0}" -gt 0 ]; then break; fi
    sleep 0.3
done

release_barrier
wait "$LOCKER_PID" 2>/dev/null || true

if [ "$rc" = "124" ]; then
    finish HANG "unrelated database's subscribe stalled past ${DEADLINE}s (cluster-wide stall reproduced)"
elif [ "${installed:-0}" -gt 0 ]; then
    finish PASS "unrelated database's subscribe was dispatched (installed) within ${DEADLINE}s"
else
    finish FAIL "unrelated database's subscribe returned (rc=$rc) but was not dispatched to its worker"
fi
