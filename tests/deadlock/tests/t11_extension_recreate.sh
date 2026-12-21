#!/usr/bin/env bash
# Recreating an extension replaces live subscriptions and restores its new catalog.
set -uo pipefail
source "$(dirname "$0")/../lib.sh"
TEST_NAME="t11_extension_recreate"
MESSAGES="${MESSAGES:-20}"
DEADLINE="${DEADLINE:-20}"

start_cluster
trap 'stop_cluster' EXIT
setup_extension

psql_run <<'SQL' >/dev/null || finish ERROR "callback setup failed"
CREATE TABLE public.received (cb text NOT NULL, payload text NOT NULL);
CREATE FUNCTION public.old_cb(bytea) RETURNS void LANGUAGE sql AS
  $$ INSERT INTO public.received VALUES ('old', convert_from($1, 'UTF8')) $$;
CREATE FUNCTION public.new_cb(bytea) RETURNS void LANGUAGE sql AS
  $$ INSERT INTO public.received VALUES ('new', convert_from($1, 'UTF8')) $$;
CREATE FUNCTION public.restored_cb(bytea) RETURNS void LANGUAGE sql AS
  $$ INSERT INTO public.received VALUES ('restored', convert_from($1, 'UTF8')) $$;
SQL

# Observe actual callback execution, rather than assuming catalog insertion
# means the asynchronous broker subscription is ready. Probe rows are excluded
# from the final assertions, including probes still in flight after readiness.
probe_callback() {
    local subject="$1" cb="$2" deadline=$(( $(date +%s) + DEADLINE ))
    while [ "$(date +%s)" -lt "$deadline" ]; do
        psql_run -c "SELECT nats_publish_text('$subject', 'warmup');" >/dev/null || return 1
        [ "$(psql_q -c "SELECT count(*) FROM public.received WHERE cb = '$cb' AND payload = 'warmup';")" -gt 0 ] && return 0
        sleep 0.2
    done
    return 1
}

psql_run -c "SELECT nats_subscribe('recreate.sub', 'old_cb(bytea)'::regprocedure::oid);" >/dev/null \
    || finish ERROR "initial subscribe failed"
probe_callback recreate.sub old || finish FAIL "old callback never became active"
psql_run -c 'TRUNCATE public.received;' >/dev/null || finish ERROR "warmup cleanup failed"
WORKER_PID="$(psql_q -c "SELECT pid FROM pg_stat_activity WHERE backend_type LIKE 'pgnats_bgw_subscriber_%' ORDER BY pid LIMIT 1;")"
[ -n "$WORKER_PID" ] || finish ERROR "could not find worker pid"

# One transaction hides the absent-extension state from the polling worker.
# A populated replacement catalog also exercises restoration, not just clearing.
psql_run <<SQL >/dev/null || finish ERROR "recreating the extension failed"
BEGIN;
DROP EXTENSION pgnats CASCADE;
CREATE EXTENSION pgnats;
CREATE SERVER nats_srv FOREIGN DATA WRAPPER pgnats_fdw OPTIONS (host '$NATS_HOST', port '$NATS_PORT');
INSERT INTO pgnats.subscriptions VALUES ('restored.sub', 'public.restored_cb');
COMMIT;
SQL

# No nats_subscribe for restored.sub: only catalog restoration can activate it.
probe_callback restored.sub restored || finish FAIL "replacement catalog subscription was not restored"
psql_run -c "SELECT nats_subscribe('recreate.sub', 'new_cb(bytea)'::regprocedure::oid);" >/dev/null \
    || finish ERROR "replacement subscribe failed"
probe_callback recreate.sub new || finish FAIL "new callback never became active"
psql_run -c "SELECT nats_publish_text('recreate.sub', i::text), nats_publish_text('restored.sub', i::text) FROM generate_series(1, $MESSAGES) AS i;" >/dev/null \
    || finish ERROR "publishing test messages failed"

local_deadline=$(( $(date +%s) + DEADLINE ))
while [ "$(date +%s)" -lt "$local_deadline" ]; do
    got="$(psql_q -c "SELECT count(*) FROM public.received WHERE cb IN ('new','restored') AND payload <> 'warmup';")"
    [ "${got:-0}" -ge "$((MESSAGES * 2))" ] && break
    sleep 0.2
 done

for cb in new restored; do
    actual="$(psql_q -c "SELECT count(*) || '|' || count(DISTINCT payload) || '|' || count(*) FILTER (WHERE payload IN (SELECT i::text FROM generate_series(1, $MESSAGES) i)) FROM public.received WHERE cb = '$cb' AND payload <> 'warmup';")"
    [ "$actual" = "$MESSAGES|$MESSAGES|$MESSAGES" ] \
        || finish FAIL "$cb callback payloads were missing, duplicated, or unexpected: $actual"
done
old_rows="$(psql_q -c "SELECT count(*) FROM public.received WHERE cb = 'old' AND payload <> 'warmup';")"
[ "$old_rows" = "0" ] || finish FAIL "old callback still ran $old_rows times"
pid_now="$(psql_q -c "SELECT pid FROM pg_stat_activity WHERE backend_type LIKE 'pgnats_bgw_subscriber_%' ORDER BY pid LIMIT 1;")"
[ -n "$pid_now" ] && [ "$pid_now" = "$WORKER_PID" ] \
    || finish FAIL "worker restarted or exited ($WORKER_PID -> ${pid_now:-none})"
finish PASS "same worker restored the replacement catalog; new and restored callbacks each received $MESSAGES unique messages, old callback received none"
