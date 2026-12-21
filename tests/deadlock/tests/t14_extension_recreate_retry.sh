#!/usr/bin/env bash
# A transient catalog read failure must leave recreation pending for retry.
set -uo pipefail
source "$(dirname "$0")/../lib.sh"
TEST_NAME="t14_extension_recreate_retry"
DEADLINE="${DEADLINE:-20}"
WORKER_PID=""
CALLBACK_LOCKER_PID=""
LOCKER_PID=""
cleanup() {
    stop_cluster
    if [ -n "$CALLBACK_LOCKER_PID" ]; then wait "$CALLBACK_LOCKER_PID" 2>/dev/null || true; fi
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
    PERFORM set_config('lock_timeout', '0', false);
    PERFORM pg_advisory_lock($BARRIER_KEY);
    PERFORM pg_advisory_unlock($BARRIER_KEY);
  END IF;
  PERFORM set_config('lock_timeout', '100ms', false);
  INSERT INTO public.received VALUES ('old', convert_from(b, 'UTF8'));
END
\$\$;
CREATE FUNCTION public.new_cb(bytea) RETURNS void LANGUAGE sql AS
  \$\$ INSERT INTO public.received VALUES ('new', convert_from(\$1, 'UTF8')) \$\$;
SQL
psql_run -c "SELECT nats_subscribe('retry.sub', 'old_cb(bytea)'::regprocedure::oid);" >/dev/null || finish ERROR "initial subscribe failed"
ready_deadline=$(( $(date +%s) + DEADLINE ))
ready=0
while [ "$(date +%s)" -lt "$ready_deadline" ]; do
    psql_run -c "SELECT nats_publish_text('retry.sub', 'warmup');" >/dev/null || finish ERROR "warmup publish failed"
    ready="$(psql_q -c "SELECT count(*) FROM public.received WHERE cb = 'old';")"
    [ "${ready:-0}" -gt 0 ] && break
    sleep 0.2
done
[ "${ready:-0}" -gt 0 ] || finish FAIL "old callback never set the worker lock timeout"
WORKER_PID="$(psql_q -c "SELECT pid FROM pg_stat_activity WHERE backend_type LIKE 'pgnats_bgw_subscriber_%' ORDER BY pid LIMIT 1;")"
[ -n "$WORKER_PID" ] || finish ERROR "could not find worker pid"
# Pause at a known callback boundary. SIGSTOP can freeze the worker inside a
# catalog transaction or while holding a lightweight lock needed by DROP.
start_barrier_locker CALLBACK_LOCKER_PID
barrier_deadline=$(( $(date +%s) + DEADLINE ))
held=0
while [ "$(date +%s)" -lt "$barrier_deadline" ]; do
    held="$(psql_q -c "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND granted AND classid = 0 AND objid = $BARRIER_KEY AND objsubid = 1;")"
    [ "${held:-0}" -gt 0 ] && break
    sleep 0.1
done
[ "${held:-0}" -gt 0 ] || finish ERROR "callback barrier was not acquired"
psql_run -c "SELECT nats_publish_text('retry.sub', 'block');" >/dev/null || finish ERROR "blocking publish failed"
wait_for_wait_event 'pgnats_bgw_subscriber_%' advisory "$DEADLINE" \
    || finish FAIL "worker never reached the callback barrier"
log "old callback is waiting on the observed barrier"
psql_run <<SQL >/dev/null || finish ERROR "recreation failed"
BEGIN;
SET LOCAL statement_timeout = '10s';
DROP EXTENSION pgnats CASCADE;
CREATE EXTENSION pgnats;
CREATE SERVER nats_srv FOREIGN DATA WRAPPER pgnats_fdw OPTIONS (host '$NATS_HOST', port '$NATS_PORT');
INSERT INTO pgnats.subscriptions VALUES ('retry.sub', 'public.new_cb');
COMMIT;
SQL
log "replacement catalog created"

# Hold an exclusive table lock in a separate backend. The marker/release table
# is outside the extension, so the driver can release it without acquiring the
# locked relation. Observe the granted lock before resuming the worker.
psql_run <<'SQL' >/dev/null 2>&1 &
BEGIN;
LOCK TABLE pgnats.subscriptions IN ACCESS EXCLUSIVE MODE;
DO $$
DECLARE i int := 0;
BEGIN
  WHILE NOT EXISTS (SELECT 1 FROM public.release_flags WHERE id = 14) LOOP
    PERFORM pg_sleep(0.1);
    i := i + 1;
    IF i > 600 THEN RAISE EXCEPTION 'lock release not signaled'; END IF;
  END LOOP;
END
$$;
COMMIT;
SQL
LOCKER_PID=$!
lock_deadline=$(( $(date +%s) + DEADLINE ))
held=0
while [ "$(date +%s)" -lt "$lock_deadline" ]; do
    held="$(psql_q -c "SELECT count(*) FROM pg_locks WHERE relation = 'pgnats.subscriptions'::regclass AND mode = 'AccessExclusiveLock' AND granted;")"
    [ "${held:-0}" -gt 0 ] && break
    sleep 0.1
done
[ "${held:-0}" -gt 0 ] || finish ERROR "replacement catalog lock was not acquired"
log "replacement catalog lock acquired; releasing the callback"
release_barrier || finish ERROR "could not release callback barrier"
wait "$CALLBACK_LOCKER_PID" || finish ERROR "callback barrier locker failed"
CALLBACK_LOCKER_PID=""
failure_deadline=$(( $(date +%s) + DEADLINE ))
while [ "$(date +%s)" -lt "$failure_deadline" ]; do
    grep -q 'Failed to reload subscriptions' "$DATADIR/pg.log" && break
    sleep 0.1
done
grep -q 'Failed to reload subscriptions' "$DATADIR/pg.log" || finish FAIL "no failed reload was observed under the catalog lock"
log "observed the expected reload failure"
psql_run -c 'INSERT INTO public.release_flags VALUES (14);' >/dev/null || finish ERROR "could not release catalog lock"
wait "$LOCKER_PID" || finish ERROR "catalog locker failed"
LOCKER_PID=""

# Do not subscribe again: only automatic retry can activate new_cb.
ready_deadline=$(( $(date +%s) + DEADLINE ))
ready=0
while [ "$(date +%s)" -lt "$ready_deadline" ]; do
    psql_run -c "SELECT nats_publish_text('retry.sub', 'warmup');" >/dev/null || finish ERROR "retry probe failed"
    ready="$(psql_q -c "SELECT count(*) FROM public.received WHERE cb = 'new' AND payload = 'warmup';")"
    [ "${ready:-0}" -gt 0 ] && break
    sleep 0.2
done
[ "${ready:-0}" -gt 0 ] || finish FAIL "worker did not retry catalog restoration after the lock was released"
psql_run -c "SELECT nats_publish_text('retry.sub', 'final');" >/dev/null || finish ERROR "final publish failed"
final_deadline=$(( $(date +%s) + DEADLINE ))
final_rows=0
while [ "$(date +%s)" -lt "$final_deadline" ]; do
    final_rows="$(psql_q -c "SELECT count(*) FROM public.received WHERE cb = 'new' AND payload = 'final';")"
    [ "${final_rows:-0}" -gt 0 ] && break
    sleep 0.1
done
[ "$final_rows" = "1" ] || finish FAIL "restored callback did not receive the final payload exactly once"
pid_now="$(psql_q -c "SELECT pid FROM pg_stat_activity WHERE backend_type LIKE 'pgnats_bgw_subscriber_%' ORDER BY pid LIMIT 1;")"
[ -n "$pid_now" ] && [ "$pid_now" = "$WORKER_PID" ] || finish FAIL "worker restarted or exited ($WORKER_PID -> ${pid_now:-none})"
finish PASS "same worker retried the failed catalog reload and restored the callback without another subscribe"
