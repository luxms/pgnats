#!/usr/bin/env bash
# t10_callback_failure_rollback.sh — a failed callback leaves no writes behind.
#
# The subscriber ran each callback inside BackgroundWorker::transaction, which
# commits whatever the body returns. call_function catches the callback's
# error and returns Err, so the rows the callback wrote before raising were
# committed. An error raised by the commit itself (a deferred constraint) was
# not caught at all: the worker exited and the next message was lost.
#
# One subscription, four messages published in order from one
# session (NATS delivers them in order on one subscription):
#   ok1  — callback succeeds;
#   bad1 — callback inserts a row, then raises;
#   fk1  — callback succeeds, but its row breaks a deferred foreign key, so
#          the commit fails;
#   ok2  — callback succeeds.
# Once ok2 is in the table, the table must hold exactly ok1 and ok2, and the
# worker must be the one that started the test.
# The sequence must record four insert attempts, including the two rolled back
# inserts, so dropping a failing message cannot make this test pass.
#
# Pre-fix: bad1 is committed (FAIL), or the worker dies on fk1 and ok2 never
#          arrives (HANG).
# Fixed:   bad1 and fk1 are rolled back, the worker carries on.

set -uo pipefail
source "$(dirname "$0")/../lib.sh"
TEST_NAME="t10_callback_failure_rollback"

DEADLINE="${DEADLINE:-20}"

start_cluster
trap 'stop_cluster' EXIT
setup_extension

psql_run <<'SQL' >/dev/null
CREATE TABLE public.parent (id int PRIMARY KEY);
CREATE TABLE public.received (
    id bigserial PRIMARY KEY,
    v text NOT NULL,
    parent int REFERENCES public.parent DEFERRABLE INITIALLY DEFERRED
);
CREATE OR REPLACE FUNCTION public.rb_cb(b bytea) RETURNS void LANGUAGE plpgsql AS $$
DECLARE v text := convert_from(b, 'UTF8');
BEGIN
  INSERT INTO public.received (v, parent)
  VALUES (v, CASE WHEN v LIKE 'fk%' THEN 1 END);
  IF v LIKE 'bad%' THEN
    RAISE EXCEPTION 'callback failed for %', v;
  END IF;
END $$;
SQL
sleep 2

psql_run -c "SELECT nats_subscribe('rb.sub', 'rb_cb(bytea)'::regprocedure::oid);" >/dev/null
wait_for_subscription 'rb.sub' 15 \
    || { dump_wait_events; finish FAIL "subscription rb.sub never installed"; }

WORKER_PID="$(psql_q -c "SELECT pid FROM pg_stat_activity WHERE backend_type LIKE 'pgnats_bgw_subscriber_%' ORDER BY pid LIMIT 1;")"
[ -n "$WORKER_PID" ] || finish ERROR "could not find worker pid"

psql_run \
    -c "SELECT nats_publish_text('rb.sub', 'ok1');" \
    -c "SELECT nats_publish_text('rb.sub', 'bad1');" \
    -c "SELECT nats_publish_text('rb.sub', 'fk1');" \
    -c "SELECT nats_publish_text('rb.sub', 'ok2');" >/dev/null

got=""
local_deadline=$(( $(date +%s) + DEADLINE ))
while [ "$(date +%s)" -lt "$local_deadline" ]; do
    got="$(psql_q -c "SELECT count(*) FROM public.received WHERE v = 'ok2';")"
    [ "${got:-0}" -gt 0 ] && break
    sleep 0.3
done

rows="$(psql_q -c "SELECT string_agg(v, ',' ORDER BY id) FROM public.received;")"
attempts="$(psql_q -c "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM public.received_id_seq;")"
last_id="$(psql_q -c "SELECT id FROM public.received WHERE v = 'ok2';")"
pid_now="$(psql_q -c "SELECT pid FROM pg_stat_activity WHERE backend_type LIKE 'pgnats_bgw_subscriber_%' ORDER BY pid LIMIT 1;")"
log "rows: ${rows:-<none>}; insert attempts: ${attempts:-<none>}; worker pid before=$WORKER_PID now=${pid_now:-<none>}"

if [ "${got:-0}" -eq 0 ]; then
    dump_wait_events
    finish HANG "ok2 never arrived within ${DEADLINE}s (rows: ${rows:-<none>}; worker died on the failed commit?)"
elif [ "$rows" != "ok1,ok2" ]; then
    finish FAIL "failed callbacks left rows behind: ${rows} (expected ok1,ok2)"
elif [ "$attempts" != "4" ] || [ "$last_id" != "4" ]; then
    finish FAIL "expected four callback insert attempts with ok2 last (attempts=${attempts:-<none>}; ok2 id=${last_id:-<none>})"
elif [ "$pid_now" != "$WORKER_PID" ]; then
    finish FAIL "rows correct but the worker restarted (pid $WORKER_PID -> ${pid_now:-<none>})"
else
    finish PASS "raised error and failed commit both rolled back; worker $WORKER_PID kept running"
fi
