#!/usr/bin/env bash
# t04_queue_saturation.sh — bounded overload: SQLSTATE 53400, no hang.
#
# Findings E/F/G + backpressure: when the ingress ring / per-worker mailbox is
# full (here simulated by wedging the worker so the launcher cannot deliver),
# backends must receive a bounded overload error — never an unbounded hang —
# and that error must be the documented SQLSTATE 53400 (configuration limit
# exceeded), not a generic timeout.
#
# This test genuinely fills the ingress ring (64 KiB = MESSAGE_BUS_SIZE) with
# large-subject control messages so the launcher exhausts its budget and stops
# draining; a subsequent subscribe then hits `EnqueueError::Full` -> SQLSTATE
# 53400. `overload > 0` (not `admitted > 0`) is required, so the test cannot
# pass vacuously on "everything was admitted".
#
# The pre-fix enqueue blocks on `bus.exclusive()` while the launcher holds the
# lock: the first subscribe under saturation hangs indefinitely.
#
# Runtime is bounded: we stop at the FIRST 53400, so the cost is one enqueue
# deadline (a launcher-branch constant) plus the admitted fill.

set -uo pipefail
source "$(dirname "$0")/../lib.sh"
TEST_NAME="t04_queue_saturation"

# Saturation budget: enough large subjects to over-fill the 64 KiB ring
# (~18 × (SAT_SUBJ_LEN + header)); the loop stops at the first 53400.
N_SAT="${N_SAT:-64}"
SAT_SUBJ_LEN="${SAT_SUBJ_LEN:-3500}"
# Watchdog for the whole saturation. Must exceed the launcher-branch enqueue
# deadline (the time a single overloaded subscribe waits before returning
# EnqueueError::Full); bump via -e DEADLINE if the launcher uses a longer one.
DEADLINE="${DEADLINE:-30}"

start_cluster
trap 'stop_cluster' EXIT
setup_extension

psql_run <<'SQL' >/dev/null
CREATE TABLE public.sat_results (i int PRIMARY KEY, status text, sqlstate text);
CREATE OR REPLACE FUNCTION public.slow(bytea) RETURNS text LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_advisory_lock(4242);
  PERFORM pg_advisory_unlock(4242);
  RETURN 's';
END $$;
-- Issue subscribes with large subjects, recording each outcome, and stop at
-- the first error (the overload). Returns the index of the first error, or 0
-- if the ring was never filled.
CREATE OR REPLACE FUNCTION public.saturate(n int, subjlen int) RETURNS int
LANGUAGE plpgsql AS $$
DECLARE i int; subj text; st text;
BEGIN
  FOR i IN 1..n LOOP
    subj := 'sat' || i || repeat('x', subjlen);
    BEGIN
      PERFORM nats_subscribe(subj, 'pg_catalog.md5(bytea)'::regprocedure::oid);
      INSERT INTO public.sat_results VALUES (i, 'admitted', NULL);
    EXCEPTION WHEN OTHERS THEN
      GET STACKED DIAGNOSTICS st = RETURNED_SQLSTATE;
      INSERT INTO public.sat_results VALUES (i, 'error', st);
      RETURN i;
    END;
  END LOOP;
  RETURN 0;
END $$;
SQL
sleep 2

# Wedge the worker and force the launcher into the flush-wait (pre-fix) /
# fill DB1's mailbox (fixed).
psql_run -c "SELECT nats_subscribe('slow.sub', 'slow(bytea)'::regprocedure::oid);" >/dev/null
wait_for_subscription 'slow.sub' 15 \
    || { dump_wait_events; finish FAIL "subscription slow.sub never installed"; }
start_barrier_locker LOCKER_PID
sleep 1
trigger_callback_blocking 'slow.sub' 25 \
    || { dump_wait_events; finish FAIL "worker never blocked on the barrier"; }
psql_run -c "SELECT nats_subscribe('slow.mid', 'pg_catalog.md5(bytea)'::regprocedure::oid);" >/dev/null
wait_for_wait_event 'pgnats_bgw_launcher%' 'MessageQueueSend' 15 \
    || { dump_wait_events; finish FAIL "launcher never flush-waited"; }
log "worker wedged; launcher flush-waiting (delivery stalled)"

# Saturate under a watchdog: fill the ring, then observe the first 53400.
rc="$(psql_watch "$DEADLINE" postgres "SELECT public.saturate($N_SAT, $SAT_SUBJ_LEN);")"
rc="${rc##*$'\n'}"

release_barrier
wait "$LOCKER_PID" 2>/dev/null || true

# Count outcomes.
admitted="$(psql_q -c "SELECT count(*) FROM public.sat_results WHERE status = 'admitted';")"
overload_53400="$(psql_q -c "SELECT count(*) FROM public.sat_results WHERE status = 'error' AND sqlstate = '53400';")"
bad_sqlstate="$(psql_q -c "SELECT count(*) FROM public.sat_results WHERE status = 'error' AND sqlstate <> '53400';")"

log "saturation: admitted=$admitted overload(53400)=$overload_53400 bad_sqlstate=$bad_sqlstate"

if [ "$rc" = "124" ]; then
    dump_wait_events
    finish HANG "saturation blocked past ${DEADLINE}s (overload not bounded)"
elif [ "${bad_sqlstate:-0}" -gt 0 ]; then
    finish FAIL "overload used an unexpected SQLSTATE (expected 53400)"
elif [ "${overload_53400:-0}" -gt 0 ]; then
    finish PASS "no hang; observed $overload_53400 overload(s) with SQLSTATE 53400 (admitted=$admitted)"
else
    finish FAIL "no 53400 observed after $N_SAT subscribes — ring/budget was never filled (need a test-only budget knob?)"
fi
