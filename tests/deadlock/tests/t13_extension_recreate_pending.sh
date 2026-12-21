#!/usr/bin/env bash
# Queued payloads from the old subscription must not reach a replacement
# callback on the same subject. An advisory lock blocks only the PostgreSQL
# worker thread, leaving its Tokio subscription task able to queue messages.
set -uo pipefail
source "$(dirname "$0")/../lib.sh"
TEST_NAME="t13_extension_recreate_pending"
MESSAGES="${MESSAGES:-20}"
DEADLINE="${DEADLINE:-20}"
LOCKER_PID=""
cleanup() {
    stop_cluster
    if [ -n "$LOCKER_PID" ]; then
        wait "$LOCKER_PID" 2>/dev/null || true
    fi
}
start_cluster
trap cleanup EXIT
setup_extension
psql_run <<SQL >/dev/null || finish ERROR "callback setup failed"
CREATE TABLE public.received (cb text NOT NULL, payload text NOT NULL);
CREATE FUNCTION public.old_cb(b bytea) RETURNS void LANGUAGE plpgsql AS \$\$
DECLARE value text := convert_from(b, 'UTF8');
BEGIN
  IF value = 'block' THEN
    PERFORM pg_advisory_lock($BARRIER_KEY);
    PERFORM pg_advisory_unlock($BARRIER_KEY);
  END IF;
  INSERT INTO public.received VALUES ('old', value);
END
\$\$;
CREATE FUNCTION public.new_cb(bytea) RETURNS void LANGUAGE sql AS
  \$\$ INSERT INTO public.received VALUES ('new', convert_from(\$1, 'UTF8')) \$\$;
SQL
probe_callback() {
    local cb="$1" deadline=$(( $(date +%s) + DEADLINE ))
    while [ "$(date +%s)" -lt "$deadline" ]; do
        psql_run -c "SELECT nats_publish_text('pending.sub', 'warmup');" >/dev/null || return 1
        [ "$(psql_q -c "SELECT count(*) FROM public.received WHERE cb = '$cb' AND payload = 'warmup';")" -gt 0 ] && return 0
        sleep 0.2
    done
    return 1
}
psql_run -c "SELECT nats_subscribe('pending.sub', 'old_cb(bytea)'::regprocedure::oid);" >/dev/null \
    || finish ERROR "initial subscribe failed"
probe_callback old || finish FAIL "old callback never became active"
WORKER_PID="$(psql_q -c "SELECT pid FROM pg_stat_activity WHERE backend_type LIKE 'pgnats_bgw_subscriber_%' ORDER BY pid LIMIT 1;")"
[ -n "$WORKER_PID" ] || finish ERROR "could not find worker pid"

start_barrier_locker LOCKER_PID
# Observe the lock holder before triggering the callback; no fixed startup sleep.
lock_deadline=$(( $(date +%s) + DEADLINE ))
held=0
while [ "$(date +%s)" -lt "$lock_deadline" ]; do
    held="$(psql_q -c "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND granted AND classid = 0 AND objid = $BARRIER_KEY AND objsubid = 1;")"
    [ "${held:-0}" -gt 0 ] && break
    sleep 0.1
 done
[ "${held:-0}" -gt 0 ] || finish ERROR "barrier locker never acquired its lock"
psql_run -c "SELECT nats_publish_text('pending.sub', 'block');" >/dev/null \
    || finish ERROR "publishing blocking callback failed"
wait_for_wait_event 'pgnats_bgw_subscriber_%' advisory "$DEADLINE" \
    || finish FAIL "old callback never blocked on the advisory barrier"

# Publish below the bounded queue capacity while the old task is still active.
# Publishing flushes to the broker; the main thread remains blocked while Tokio
# receives these payloads. The original untagged queue delivers them to new_cb.
psql_run -c "SELECT nats_publish_text('pending.sub', 'old-' || i::text) FROM generate_series(1, $MESSAGES) i;" >/dev/null \
    || finish ERROR "publishing old payloads failed"
# Hold the observed barrier beyond the worker's 250ms outer service budget, so
# it checks extension identity before draining its next callback batch. This
# timing guard complements the lock barrier; it is not subscription readiness.
budget_deadline=$(( $(date +%s) + 2 ))
while [ "$(date +%s)" -lt "$budget_deadline" ]; do
    [ "$(psql_q -c "SELECT count(*) FROM pg_stat_activity WHERE pid = $WORKER_PID AND wait_event = 'advisory';")" = "1" ] \
        || finish FAIL "worker left the callback barrier before recreation"
    sleep 0.1
 done
psql_run <<SQL >/dev/null || finish ERROR "recreating extension failed"
BEGIN;
DROP EXTENSION pgnats CASCADE;
CREATE EXTENSION pgnats;
CREATE SERVER nats_srv FOREIGN DATA WRAPPER pgnats_fdw OPTIONS (host '$NATS_HOST', port '$NATS_PORT');
INSERT INTO pgnats.subscriptions VALUES ('pending.sub', 'public.new_cb');
COMMIT;
SQL
release_barrier
wait "$LOCKER_PID" 2>/dev/null || true
LOCKER_PID=""
# Do not truncate any observations after release: old-generation delivery must
# remain visible. No subscribe call here; replacement catalog restoration owns it.
probe_callback new || finish FAIL "replacement callback was not restored"
psql_run -c "SELECT nats_publish_text('pending.sub', 'new-' || i::text) FROM generate_series(1, $MESSAGES) i;" >/dev/null \
    || finish ERROR "publishing new payloads failed"
local_deadline=$(( $(date +%s) + DEADLINE ))
while [ "$(date +%s)" -lt "$local_deadline" ]; do
    got="$(psql_q -c "SELECT count(*) FROM public.received WHERE cb = 'new' AND payload LIKE 'new-%';")"
    [ "${got:-0}" -ge "$MESSAGES" ] && break
    sleep 0.2
 done
leaked="$(psql_q -c "SELECT count(*) FROM public.received WHERE cb = 'new' AND (payload LIKE 'old-%' OR payload = 'block');")"
[ "$leaked" = "0" ] || finish FAIL "replacement callback received $leaked old-generation payloads"
actual="$(psql_q -c "SELECT count(*) || '|' || count(DISTINCT payload) || '|' || count(*) FILTER (WHERE payload IN (SELECT 'new-' || i::text FROM generate_series(1, $MESSAGES) i)) FROM public.received WHERE cb = 'new' AND payload <> 'warmup';")"
[ "$actual" = "$MESSAGES|$MESSAGES|$MESSAGES" ] || finish FAIL "new callback payloads missing, duplicated, or unexpected: $actual"
completed="$(psql_q -c "SELECT count(*) FROM public.received WHERE cb = 'old' AND payload = 'block';")"
[ "$completed" = "1" ] || finish FAIL "in-flight old callback did not complete exactly once"
pid_now="$(psql_q -c "SELECT pid FROM pg_stat_activity WHERE backend_type LIKE 'pgnats_bgw_subscriber_%' ORDER BY pid LIMIT 1;")"
[ -n "$pid_now" ] && [ "$pid_now" = "$WORKER_PID" ] || finish FAIL "worker restarted or exited ($WORKER_PID -> ${pid_now:-none})"
finish PASS "same worker completed its in-flight callback, discarded old-generation payloads, and delivered $MESSAGES unique new payloads"
