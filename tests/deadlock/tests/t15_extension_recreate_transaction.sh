#!/usr/bin/env bash
# A subscribe issued inside an uncommitted recreation transaction belongs to a
# future extension generation; retain it until commit rather than discarding it.
set -uo pipefail
source "$(dirname "$0")/../lib.sh"
TEST_NAME="t15_extension_recreate_transaction"
DEADLINE="${DEADLINE:-20}"
MESSAGES="${MESSAGES:-20}"
SECOND_NATS_PID=""
SECOND_NATS_DIR=""
cleanup() {
    stop_cluster
    if [ -n "$SECOND_NATS_PID" ]; then
        kill "$SECOND_NATS_PID" 2>/dev/null || true
        wait "$SECOND_NATS_PID" 2>/dev/null || true
    fi
    if [ -n "$SECOND_NATS_DIR" ]; then rm -rf "$SECOND_NATS_DIR"; fi
}
start_cluster
trap cleanup EXIT
setup_extension

# The committed recreation switches to a second task-owned broker. A worker
# retaining the previous configuration cannot receive the subsequent messages.
# Find an unused port, then verify this process (not an existing broker) starts.
SECOND_NATS_PORT=$(( 40000 + NATS_PORT % 20000 ))
port_found=0
for _ in $(seq 1 100); do
    if [ "$SECOND_NATS_PORT" != "$NATS_PORT" ] &&
        ! (exec 3<>"/dev/tcp/$NATS_HOST/$SECOND_NATS_PORT") 2>/dev/null; then
        port_found=1
        break
    fi
    SECOND_NATS_PORT=$(( SECOND_NATS_PORT + 1 ))
done
[ "$port_found" = "1" ] || finish ERROR "could not find an unused second broker port"
SECOND_NATS_DIR="$(mktemp -d "${TMPDIR:-/tmp}/pgnats-recreate-nats.XXXXXX")" \
    || finish ERROR "could not create second broker directory"
nats-server -a "$NATS_HOST" -p "$SECOND_NATS_PORT" -sd "$SECOND_NATS_DIR" >"$SECOND_NATS_DIR/nats.log" 2>&1 &
SECOND_NATS_PID=$!
broker_deadline=$(( $(date +%s) + DEADLINE ))
broker_ready=0
while [ "$(date +%s)" -lt "$broker_deadline" ]; do
    kill -0 "$SECOND_NATS_PID" 2>/dev/null || finish ERROR "second broker process exited"
    if grep -q 'Server is ready' "$SECOND_NATS_DIR/nats.log" &&
        (exec 3<>"/dev/tcp/$NATS_HOST/$SECOND_NATS_PORT") 2>/dev/null; then
        broker_ready=1
        break
    fi
    sleep 0.1
done
[ "$broker_ready" = "1" ] || finish ERROR "second broker never became ready"
log "committed recreation will switch broker from $NATS_PORT to $SECOND_NATS_PORT"
psql_run <<'SQL' >/dev/null || finish ERROR "callback setup failed"
CREATE TABLE public.received (payload text NOT NULL);
CREATE TABLE public.old_received (payload text NOT NULL);
CREATE FUNCTION public.old_cb(bytea) RETURNS void LANGUAGE sql AS
  $$ INSERT INTO public.old_received VALUES (convert_from($1, 'UTF8')) $$;
CREATE FUNCTION public.new_cb(bytea) RETURNS void LANGUAGE sql AS
  $$ INSERT INTO public.received VALUES (convert_from($1, 'UTF8')) $$;
SQL
wait_for_backend 'pgnats_bgw_subscriber_%' "$DEADLINE" || finish ERROR "worker never started"
WORKER_PID="$(psql_q -c "SELECT pid FROM pg_stat_activity WHERE backend_type LIKE 'pgnats_bgw_subscriber_%' ORDER BY pid LIMIT 1;")"
[ -n "$WORKER_PID" ] || finish ERROR "could not find worker pid"

probe_old() {
    local subject="$1" payload="${2:-$1}" deadline=$(( $(date +%s) + DEADLINE ))
    while [ "$(date +%s)" -lt "$deadline" ]; do
        psql_run -c "SELECT nats_publish_text('$subject', '$payload');" >/dev/null || return 1
        [ "$(psql_q -c "SELECT count(*) FROM public.old_received WHERE payload = '$payload';")" -gt 0 ] && return 0
        sleep 0.2
    done
    return 1
}
psql_run -c "SELECT nats_subscribe('beforeabort.sub', 'old_cb(bytea)'::regprocedure::oid);" >/dev/null \
    || finish ERROR "initial old subscribe failed"
probe_old beforeabort.sub || finish FAIL "old callback never became active"
psql_run <<SQL >/dev/null || finish ERROR "aborted recreation transaction failed"
BEGIN;
DROP EXTENSION pgnats CASCADE;
CREATE EXTENSION pgnats;
CREATE SERVER nats_srv FOREIGN DATA WRAPPER pgnats_fdw OPTIONS (host '$NATS_HOST', port '$NATS_PORT');
SELECT nats_subscribe('aborted.sub', 'new_cb(bytea)'::regprocedure::oid);
SELECT pg_sleep(3);
ROLLBACK;
SQL
probe_old beforeabort.sub original-after-rollback || finish FAIL "original subscription stopped working after rollback"
# A new old-generation command must get past the aborted future command.
psql_run -c "SELECT nats_subscribe('afterabort.sub', 'old_cb(bytea)'::regprocedure::oid);" >/dev/null \
    || finish ERROR "subscribe after rollback failed"
wait_for_subscription afterabort.sub "$DEADLINE" || finish FAIL "aborted future command blocked current-generation control"
probe_old afterabort.sub || finish FAIL "old generation stopped working after aborted recreation"
aborted_rows="$(psql_q -c "SELECT count(*) FROM pgnats.subscriptions WHERE subject = 'aborted.sub';")"
[ "$aborted_rows" = "0" ] || finish FAIL "aborted recreation left a subscription in the live catalog"

# This sleep deliberately keeps the creating transaction uncommitted across
# multiple one-second worker status polls. No fixed wait is used for callback
# readiness or delivery assertions below.
psql_run <<SQL >/dev/null || finish ERROR "recreation transaction failed"
BEGIN;
DROP EXTENSION pgnats CASCADE;
CREATE EXTENSION pgnats;
CREATE SERVER nats_srv FOREIGN DATA WRAPPER pgnats_fdw OPTIONS (host '$NATS_HOST', port '$SECOND_NATS_PORT');
SELECT nats_subscribe('transaction.sub', 'new_cb(bytea)'::regprocedure::oid);
SELECT pg_sleep(3);
COMMIT;
SQL
wait_for_subscription 'transaction.sub' "$DEADLINE" \
    || finish FAIL "subscribe issued before recreation commit was lost"
ready_deadline=$(( $(date +%s) + DEADLINE ))
ready=0
while [ "$(date +%s)" -lt "$ready_deadline" ]; do
    psql_run -c "SELECT nats_publish_text('transaction.sub', 'warmup');" >/dev/null || finish ERROR "warmup publish failed"
    ready="$(psql_q -c "SELECT count(*) FROM public.received WHERE payload = 'warmup';")"
    [ "${ready:-0}" -gt 0 ] && break
    sleep 0.2
done
[ "${ready:-0}" -gt 0 ] || finish FAIL "callback registered but never became active"
psql_run -c "SELECT nats_publish_text('transaction.sub', i::text) FROM generate_series(1, $MESSAGES) i;" >/dev/null \
    || finish ERROR "test publish failed"
delivery_deadline=$(( $(date +%s) + DEADLINE ))
while [ "$(date +%s)" -lt "$delivery_deadline" ]; do
    got="$(psql_q -c "SELECT count(*) FROM public.received WHERE payload <> 'warmup';")"
    [ "${got:-0}" -ge "$MESSAGES" ] && break
    sleep 0.2
done
actual="$(psql_q -c "SELECT count(*) || '|' || count(DISTINCT payload) || '|' || count(*) FILTER (WHERE payload IN (SELECT i::text FROM generate_series(1, $MESSAGES) i)) FROM public.received WHERE payload <> 'warmup';")"
[ "$actual" = "$MESSAGES|$MESSAGES|$MESSAGES" ] || finish FAIL "callback payloads missing, duplicated, or unexpected: $actual"
pid_now="$(psql_q -c "SELECT pid FROM pg_stat_activity WHERE backend_type LIKE 'pgnats_bgw_subscriber_%' ORDER BY pid LIMIT 1;")"
[ -n "$pid_now" ] && [ "$pid_now" = "$WORKER_PID" ] || finish FAIL "worker restarted or exited ($WORKER_PID -> ${pid_now:-none})"
finish PASS "same worker discarded aborted future control, adopted the committed broker configuration, and delivered $MESSAGES unique messages"
