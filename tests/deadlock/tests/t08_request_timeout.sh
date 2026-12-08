#!/usr/bin/env bash
# t08_request_timeout.sh — nats_request_* huge timeout must be bounded.
#
# Finding D (Phase 5): `nats_request_*` takes an attacker-controlled
# `Option<i32>` timeout (up to ~24 days) and blocks the backend in
# `rt.block_on`. Note: a request to a subject with *no* subscriber returns
# async-nats's "no responders" error immediately; the timeout only matters when
# a subscriber exists but never replies. This test installs a subscriber (the
# worker's md5 callback, which never publishes a reply) and then issues a
# request with the i32::MAX timeout.
#
# The fix clamps the timeout to a documented max (GUC
# `pgnats.request_timeout_max_ms`) and returns a bounded error.
#
# Pre-fix v2.1.0: the request blocks for the (huge) timeout — watchdog fires.
# Fixed branch:  the timeout is clamped; a bounded error is returned quickly.

set -uo pipefail
source "$(dirname "$0")/../lib.sh"
TEST_NAME="t08_request_timeout"

DEADLINE=10

start_cluster
trap 'stop_cluster' EXIT
setup_extension
sleep 2

# A subscriber that never replies: the worker's callback computes md5 and the
# worker does not publish a reply to the request inbox.
psql_run -c "SELECT nats_subscribe('req.sub', 'pg_catalog.md5(bytea)'::regprocedure::oid);" >/dev/null
wait_for_subscription 'req.sub' 15 \
    || { dump_wait_events; finish FAIL "request subscriber never installed"; }

# i32::MAX milliseconds ≈ 24.8 days. Lower the cap in the *same session* as the
# request so the fixed branch returns fast (the GUC is per-session). Pre-fix the
# GUC does not exist: the SET creates a no-op placeholder and the request blocks
# for the full (huge) timeout — the watchdog reports HANG.
rc="$(psql_watch "$DEADLINE" postgres \
    "SET pgnats.request_timeout_max_ms = 1000; SELECT nats_request_text('req.sub', 'ping', 2147483647);")"
rc="${rc##*$'\n'}"

if [ "$rc" = "124" ]; then
    finish HANG "huge-timeout request blocked past ${DEADLINE}s (unbounded wait reproduced)"
fi
# Bounded within the deadline: the clamp applied and the request returned (a
# bounded error). The suite only counts PASS/SKIP as green, so fall through and
# also exercise the negative/zero rejections before reporting PASS.
log "huge-timeout request bounded within ${DEADLINE}s (rc=$rc) — clamp applied"

# Negative and zero timeouts must be rejected quickly (a bounded error), never
# hang and never silently succeed.
for t in 0 -1; do
    rc="$(psql_watch "$DEADLINE" postgres \
        "SELECT nats_request_text('req.sub', 'ping', $t);")"
    rc="${rc##*$'\n'}"
    if [ "$rc" = "124" ]; then
        finish FAIL "timeout=$t request blocked past ${DEADLINE}s (not rejected)"
    fi
    if [ "$rc" = "0" ]; then
        finish FAIL "timeout=$t request unexpectedly returned a reply"
    fi
    log "timeout=$t rejected with rc=$rc (bounded)"
done

finish PASS "huge/negative/zero timeouts all bounded within ${DEADLINE}s"
