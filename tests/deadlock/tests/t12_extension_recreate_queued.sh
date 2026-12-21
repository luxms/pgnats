#!/usr/bin/env bash
# An old-generation subscribe queued while the worker is stopped must not
# resurrect an old callback in the replacement extension's catalog or memory.
set -uo pipefail
source "$(dirname "$0")/../lib.sh"
TEST_NAME="t12_extension_recreate_queued"
MESSAGES="${MESSAGES:-20}"
DEADLINE="${DEADLINE:-20}"
WORKER_PID=""
WORKER_STOPPED=0
cleanup() {
    if [ "$WORKER_STOPPED" = "1" ]; then
        kill -CONT "$WORKER_PID" 2>/dev/null || true
    fi
    stop_cluster
}
start_cluster
trap cleanup EXIT
setup_extension
psql_run <<'SQL' >/dev/null || finish ERROR "callback setup failed"
CREATE TABLE public.received (cb text NOT NULL, payload text NOT NULL);
CREATE FUNCTION public.old_cb(bytea) RETURNS void LANGUAGE sql AS
  $$ INSERT INTO public.received VALUES ('old', convert_from($1, 'UTF8')) $$;
CREATE FUNCTION public.new_cb(bytea) RETURNS void LANGUAGE sql AS
  $$ INSERT INTO public.received VALUES ('new', convert_from($1, 'UTF8')) $$;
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
# SIGSTOP prevents the queued control request from being processed before the
# recreation. Confirm the OS stopped it before sending the request.
WORKER_STOPPED=1
kill -STOP "$WORKER_PID" || finish ERROR "could not stop worker"
stop_deadline=$(( $(date +%s) + DEADLINE ))
while [ "$(date +%s)" -lt "$stop_deadline" ]; do
    state="$(ps -o stat= -p "$WORKER_PID")"
    [[ "$state" == *T* ]] && break
    sleep 0.1
 done
[[ "${state:-}" == *T* ]] || finish ERROR "worker did not stop"
psql_run -c "SELECT nats_subscribe('queued.sub', 'old_cb(bytea)'::regprocedure::oid);" >/dev/null \
    || finish ERROR "could not enqueue old subscribe"
psql_run <<SQL >/dev/null || finish ERROR "recreating extension failed"
BEGIN;
DROP EXTENSION pgnats CASCADE;
CREATE EXTENSION pgnats;
CREATE SERVER nats_srv FOREIGN DATA WRAPPER pgnats_fdw OPTIONS (host '$NATS_HOST', port '$NATS_PORT');
COMMIT;
SQL
kill -CONT "$WORKER_PID" || finish ERROR "could not resume worker"
WORKER_STOPPED=0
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
