#!/usr/bin/env bash
# An old-generation subscribe queued while a callback is blocked must not
# resurrect an old callback in the replacement extension's catalog or memory.
set -uo pipefail
source "$(dirname "$0")/../lib.sh"
TEST_NAME="t12_extension_recreate_queued"
MESSAGES="${MESSAGES:-20}"
DEADLINE="${DEADLINE:-20}"
WORKER_PID=""
LOCKER_PID=""
cleanup() {
    stop_cluster
    if [ -n "$LOCKER_PID" ]; then wait "$LOCKER_PID" 2>/dev/null || true; fi
}
start_cluster
trap cleanup EXIT
setup_extension
psql_run <<SQL >/dev/null || finish ERROR "callback setup failed"
CREATE TABLE public.received (cb text NOT NULL, payload text NOT NULL);
CREATE FUNCTION public.old_cb(b bytea) RETURNS void LANGUAGE plpgsql AS \$\$
BEGIN
  IF convert_from(b, 'UTF8') = 'block' THEN
    PERFORM pg_advisory_lock($BARRIER_KEY);
    PERFORM pg_advisory_unlock($BARRIER_KEY);
    RETURN;
  END IF;
  INSERT INTO public.received VALUES ('old', convert_from(b, 'UTF8'));
END
\$\$;
CREATE FUNCTION public.new_cb(bytea) RETURNS void LANGUAGE sql AS
  \$\$ INSERT INTO public.received VALUES ('new', convert_from(\$1, 'UTF8')) \$\$;
SQL
probe_callback() {
    local cb="$1" deadline=$(( $(date +%s) + DEADLINE ))
    while [ "$(date +%s)" -lt "$deadline" ]; do
        psql_run -c "SELECT nats_publish_text('queued.sub', 'warmup');" >/dev/null || return 1
        [ "$(psql_q -c "SELECT count(*) FROM public.received WHERE cb = '$cb' AND payload = 'warmup';")" -gt 0 ] && return 0
        sleep 0.2
    done
    return 1
}
psql_run -c "SELECT nats_subscribe('queued.sub', 'old_cb(bytea)'::regprocedure::oid);" >/dev/null \
    || finish ERROR "initial subscribe failed"
probe_callback old || finish FAIL "old callback never became active"
psql_run -c 'TRUNCATE public.received;' >/dev/null || finish ERROR "warmup cleanup failed"
WORKER_PID="$(psql_q -c "SELECT pid FROM pg_stat_activity WHERE backend_type LIKE 'pgnats_bgw_subscriber_%' ORDER BY pid LIMIT 1;")"
[ -n "$WORKER_PID" ] || finish ERROR "could not find worker pid"
# Hold the main thread at an observed callback boundary, without suspending
# arbitrary catalog work or lightweight-lock holders with SIGSTOP.
start_barrier_locker LOCKER_PID
barrier_deadline=$(( $(date +%s) + DEADLINE ))
held=0
while [ "$(date +%s)" -lt "$barrier_deadline" ]; do
    held="$(psql_q -c "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND granted AND classid = 0 AND objid = $BARRIER_KEY AND objsubid = 1;")"
    [ "${held:-0}" -gt 0 ] && break
    sleep 0.1
done
[ "${held:-0}" -gt 0 ] || finish ERROR "callback barrier was not acquired"
psql_run -c "SELECT nats_publish_text('queued.sub', 'block');" >/dev/null || finish ERROR "blocking publish failed"
wait_for_wait_event 'pgnats_bgw_subscriber_%' advisory "$DEADLINE" \
    || finish FAIL "worker never reached the callback barrier"
log "old callback is waiting on the observed barrier"
psql_run -c "SELECT nats_subscribe('queued.sub', 'old_cb(bytea)'::regprocedure::oid);" >/dev/null \
    || finish ERROR "could not enqueue old subscribe"
psql_run <<SQL >/dev/null || finish ERROR "recreating extension failed"
BEGIN;
SET LOCAL statement_timeout = '10s';
DROP EXTENSION pgnats CASCADE;
CREATE EXTENSION pgnats;
CREATE SERVER nats_srv FOREIGN DATA WRAPPER pgnats_fdw OPTIONS (host '$NATS_HOST', port '$NATS_PORT');
COMMIT;
SQL
release_barrier || finish ERROR "could not release callback barrier"
wait "$LOCKER_PID" || finish ERROR "callback barrier locker failed"
LOCKER_PID=""
psql_run -c "SELECT nats_subscribe('queued.sub', 'new_cb(bytea)'::regprocedure::oid);" >/dev/null \
    || finish ERROR "new subscribe failed"
probe_callback new || finish FAIL "new callback never became active"
psql_run -c "SELECT nats_publish_text('queued.sub', i::text) FROM generate_series(1, $MESSAGES) i;" >/dev/null \
    || finish ERROR "publishing test messages failed"
local_deadline=$(( $(date +%s) + DEADLINE ))
while [ "$(date +%s)" -lt "$local_deadline" ]; do
    got="$(psql_q -c "SELECT count(*) FROM public.received WHERE cb = 'new' AND payload <> 'warmup';")"
    [ "${got:-0}" -ge "$MESSAGES" ] && break
    sleep 0.2
 done
actual="$(psql_q -c "SELECT count(*) || '|' || count(DISTINCT payload) || '|' || count(*) FILTER (WHERE payload IN (SELECT i::text FROM generate_series(1, $MESSAGES) i)) FROM public.received WHERE cb = 'new' AND payload <> 'warmup';")"
[ "$actual" = "$MESSAGES|$MESSAGES|$MESSAGES" ] || finish FAIL "new callback payloads missing, duplicated, or unexpected: $actual"
old_rows="$(psql_q -c "SELECT count(*) FROM public.received WHERE cb = 'old' AND payload <> 'warmup';")"
[ "$old_rows" = "0" ] || finish FAIL "queued old subscribe resurrected old callback ($old_rows rows)"
old_catalog="$(psql_q -c "SELECT count(*) FROM pgnats.subscriptions WHERE subject = 'queued.sub' AND callback LIKE '%old_cb%';")"
[ "$old_catalog" = "0" ] || finish FAIL "queued old subscribe repopulated replacement catalog"
pid_now="$(psql_q -c "SELECT pid FROM pg_stat_activity WHERE backend_type LIKE 'pgnats_bgw_subscriber_%' ORDER BY pid LIMIT 1;")"
[ -n "$pid_now" ] && [ "$pid_now" = "$WORKER_PID" ] || finish FAIL "worker restarted or exited ($WORKER_PID -> ${pid_now:-none})"
finish PASS "queued old subscribe was discarded; same worker delivered $MESSAGES unique messages only to the new callback"
