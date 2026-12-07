#!/usr/bin/env bash
# t09_missing_worker_subscribe.sh — a subscribe for a database whose worker is
# gone must not be silently lost.
#
# The pre-fix launcher drops a Subscribe message when `workers` has no entry for
# the target database (handle_subscribe_message silently returns Ok). After the
# worker is terminated gracefully, the launcher removes it from `workers`, so a
# subsequent subscribe is enqueued, drained, and then silently dropped: the
# backend sees success but the subscription never materializes.
#
# Invariant: a subscribe for a missing worker must be surfaced — either as a
# bounded error or by (re)starting the worker so the subscription installs.
#
# Pre-fix v2.1.0: subscribe returns OK but is silently lost (FAIL).
# Fixed branch:  subscribe errors OR the worker is restarted and the
#                subscription installs.

set -uo pipefail
source "$(dirname "$0")/../lib.sh"
TEST_NAME="t09_missing_worker_subscribe"

DEADLINE=20

start_cluster
trap 'stop_cluster' EXIT
setup_extension
sleep 2

# Terminate the worker gracefully (pg_terminate_backend -> SIGTERM), so the
# launcher processes SubscriberExit and removes it from `workers`.
WORKER_PID="$(psql_q -c "SELECT pid FROM pg_stat_activity WHERE backend_type LIKE 'pgnats_bgw_subscriber_%' ORDER BY pid LIMIT 1;")"
if [ -z "$WORKER_PID" ]; then
    finish ERROR "could not find worker pid"
fi
log "terminating worker pid $WORKER_PID"
psql_run -c "SELECT pg_terminate_backend($WORKER_PID);" >/dev/null

# Wait for the worker to disappear.
local_deadline=$(( $(date +%s) + 15 ))
while [ "$(date +%s)" -lt "$local_deadline" ]; do
    alive="$(psql_q -c "SELECT count(*) FROM pg_stat_activity WHERE backend_type LIKE 'pgnats_bgw_subscriber_%';")"
    if [ "${alive:-1}" = "0" ]; then break; fi
    sleep 0.3
done
alive="$(psql_q -c "SELECT count(*) FROM pg_stat_activity WHERE backend_type LIKE 'pgnats_bgw_subscriber_%';")"
if [ "${alive:-1}" != "0" ]; then
    dump_wait_events
    finish ERROR "worker did not terminate after pg_terminate_backend"
fi
log "worker terminated and removed"

# Subscribe for the now-missing worker.
rc="$(psql_watch "$DEADLINE" postgres \
    "SELECT nats_subscribe('missing.sub', 'pg_catalog.md5(bytea)'::regprocedure::oid);")"
rc="${rc##*$'\n'}"

# If it returned, check whether the subscription actually materialized (i.e.
# the launcher restarted a worker) within a bounded window.
installed=""
if [ "$rc" != "124" ]; then
    local_deadline=$(( $(date +%s) + DEADLINE ))
    while [ "$(date +%s)" -lt "$local_deadline" ]; do
        installed="$(psql_q -c "SELECT count(*) FROM pgnats.subscriptions WHERE subject = 'missing.sub';")"
        if [ "${installed:-0}" -gt 0 ]; then break; fi
        sleep 0.3
    done
fi

if [ "$rc" = "124" ]; then
    finish HANG "subscribe for missing worker hung past ${DEADLINE}s"
elif [ "$rc" != "0" ]; then
    # A bounded error is acceptable: the loss is surfaced, not silent.
    finish PASS "subscribe for missing worker returned a bounded error (rc=$rc)"
elif [ "${installed:-0}" -gt 0 ]; then
    finish PASS "launcher restarted the worker and installed the subscription"
else
    finish FAIL "subscribe for missing worker returned OK but was silently lost (never installed)"
fi
