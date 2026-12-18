#!/usr/bin/env bash
# t11_extension_recreate.sh — recreating the extension drops old subscriptions.
#
# The subscriber restores its subscriptions from pgnats.subscriptions at start
# and keeps them in memory. If the extension is dropped and created again
# between two of the worker's status checks (about a second apart), the worker
# never sees it missing and keeps the subscriptions of the old extension, while
# the new subscriptions table starts empty. A callback subscribed before the
# recreation keeps being called, next to the ones subscribed after it.
#
# Deterministic: DROP EXTENSION, CREATE EXTENSION and CREATE SERVER run in one
# transaction, so no status check can see the extension missing. Then a new
# callback is subscribed to the same subject and messages are published.
#
# Pre-fix: the old callback still receives every message (FAIL).
# Fixed:   the worker sees the new extension OID, drops what it held and
#          restores from the new table; only the new callback is called.

set -uo pipefail
source "$(dirname "$0")/../lib.sh"
TEST_NAME="t11_extension_recreate"

MESSAGES="${MESSAGES:-20}"
DEADLINE="${DEADLINE:-20}"

start_cluster
trap 'stop_cluster' EXIT
setup_extension

psql_run <<'SQL' >/dev/null
CREATE TABLE public.received (id bigserial PRIMARY KEY, cb text NOT NULL);
CREATE OR REPLACE FUNCTION public.old_cb(bytea) RETURNS void LANGUAGE sql AS
  $$ INSERT INTO public.received (cb) VALUES ('old') $$;
CREATE OR REPLACE FUNCTION public.new_cb(bytea) RETURNS void LANGUAGE sql AS
  $$ INSERT INTO public.received (cb) VALUES ('new') $$;
SQL
sleep 2

psql_run -c "SELECT nats_subscribe('recreate.sub', 'old_cb(bytea)'::regprocedure::oid);" >/dev/null
wait_for_subscription 'recreate.sub' 15 \
    || { dump_wait_events; finish FAIL "subscription for old_cb never installed"; }

WORKER_PID="$(psql_q -c "SELECT pid FROM pg_stat_activity WHERE backend_type LIKE 'pgnats_bgw_subscriber_%' ORDER BY pid LIMIT 1;")"
[ -n "$WORKER_PID" ] || finish ERROR "could not find worker pid"

psql_run <<SQL >/dev/null || finish ERROR "recreating the extension failed"
BEGIN;
DROP EXTENSION pgnats CASCADE;
CREATE EXTENSION pgnats;
CREATE SERVER nats_srv FOREIGN DATA WRAPPER pgnats_fdw OPTIONS (host '$NATS_HOST', port '$NATS_PORT');
COMMIT;
SQL

# Give the worker its next status checks before publishing. The fixed worker
# logs the reload; wait for that line, but carry on without it (pre-fix never
# logs it).
reload_deadline=$(( $(date +%s) + 5 ))
while [ "$(date +%s)" -lt "$reload_deadline" ]; do
    grep -q 'dropped and created again' "$DATADIR/pg.log" 2>/dev/null && break
    sleep 0.2
done
grep -q 'dropped and created again' "$DATADIR/pg.log" 2>/dev/null \
    && log "worker reported the reload" \
    || log "worker did not report a reload"

psql_run -c "SELECT nats_subscribe('recreate.sub', 'new_cb(bytea)'::regprocedure::oid);" >/dev/null
wait_for_subscription 'recreate.sub' 15 \
    || { dump_wait_events; finish FAIL "subscription for new_cb never installed"; }

psql_run -c "SELECT nats_publish_text('recreate.sub', i::text) FROM generate_series(1, $MESSAGES) AS i;" >/dev/null

new_rows=0
local_deadline=$(( $(date +%s) + DEADLINE ))
while [ "$(date +%s)" -lt "$local_deadline" ]; do
    new_rows="$(psql_q -c "SELECT count(*) FROM public.received WHERE cb = 'new';")"
    [ "${new_rows:-0}" -ge "$MESSAGES" ] && break
    sleep 0.3
done
sleep 1  # let any callback still queued behind the last one run

new_rows="$(psql_q -c "SELECT count(*) FROM public.received WHERE cb = 'new';")"
old_rows="$(psql_q -c "SELECT count(*) FROM public.received WHERE cb = 'old';")"
pid_now="$(psql_q -c "SELECT pid FROM pg_stat_activity WHERE backend_type LIKE 'pgnats_bgw_subscriber_%' ORDER BY pid LIMIT 1;")"
log "new_cb rows=$new_rows old_cb rows=$old_rows (published $MESSAGES); worker pid before=$WORKER_PID now=${pid_now:-<none>}"

if [ "${new_rows:-0}" -lt "$MESSAGES" ]; then
    dump_wait_events
    finish HANG "new_cb got $new_rows of $MESSAGES messages within ${DEADLINE}s"
elif [ "${old_rows:-0}" -ne 0 ]; then
    finish FAIL "callback subscribed before the recreation still called: $old_rows old_cb rows for $MESSAGES messages"
elif [ "$new_rows" -ne "$MESSAGES" ]; then
    finish FAIL "new_cb ran $new_rows times for $MESSAGES messages"
else
    finish PASS "after DROP/CREATE EXTENSION only the new callback ran ($new_rows of $MESSAGES; old_cb 0)"
fi
