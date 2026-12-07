#!/usr/bin/env bash
# t04_queue_saturation.sh — bounded overload: SQLSTATE 53400, no hang.
#
# Findings E/F/G + backpressure: when the ingress ring / per-worker mailbox is
# full (here simulated by wedging the worker so the launcher cannot deliver),
# backends must receive a bounded overload error — never an unbounded hang —
# and that error must be the documented SQLSTATE 53400 (configuration limit
# exceeded), not a generic timeout.
#
# The pre-fix enqueue (`send_message_to_launcher_with_retry`) blocks on
# `bus.exclusive()` while the launcher holds the lock, and its retry loop uses
# a bare `std::thread::sleep` with no CHECK_FOR_INTERRUPTS: backends hang
# indefinitely. The fixed path returns `EnqueueError::Full` → SQLSTATE 53400.
#
# Admitted-command ordering is covered by the launcher branch's own mailbox
# unit tests; this black-box test asserts the overload SQLSTATE + no-hang.

set -uo pipefail
source "$(dirname "$0")/../lib.sh"
TEST_NAME="t04_queue_saturation"

DEADLINE=5
N_SUBS=8

start_cluster
trap 'stop_cluster' EXIT
setup_extension

psql_run <<'SQL' >/dev/null
CREATE TABLE public.sat_results (subject text PRIMARY KEY, status text, sqlstate text);
CREATE OR REPLACE FUNCTION public.slow(bytea) RETURNS text LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_advisory_lock(4242);
  PERFORM pg_advisory_unlock(4242);
  RETURN 's';
END $$;
SQL
sleep 2

# Wedge the worker and force the launcher into the flush-wait.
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
log "worker wedged; launcher flush-waiting (ring delivery stalled)"

# Saturate: issue N sequential subscribes, each in a DO block that records the
# outcome + SQLSTATE, under its own watchdog.
hangs=0
admitted=0
overload=0
bad_sqlstate=0
for i in $(seq 1 "$N_SUBS"); do
    subj="sat.s$i"
    rc="$(psql_watch "$DEADLINE" postgres \
        "DO \$\$ BEGIN PERFORM nats_subscribe('$subj', 'pg_catalog.md5(bytea)'::regprocedure::oid); INSERT INTO public.sat_results VALUES ('$subj','admitted',NULL); EXCEPTION WHEN OTHERS THEN INSERT INTO public.sat_results VALUES ('$subj','error',SQLSTATE); END \$\$;")"
    rc="${rc##*$'\n'}"
    case "$rc" in
        124) hangs=$((hangs+1)) ;;
        *)   # completed; inspect the recorded outcome
             st="$(psql_q -c "SELECT status || '|' || COALESCE(sqlstate,'-') FROM public.sat_results WHERE subject = '$subj';")"
             case "$st" in
                 admitted*) admitted=$((admitted+1)) ;;
                 "error|53400") overload=$((overload+1)) ;;
                 error*) bad_sqlstate=$((bad_sqlstate+1)) ;;
             esac
             ;;
    esac
done

release_barrier
wait "$LOCKER_PID" 2>/dev/null || true

log "saturation: admitted=$admitted overload(53400)=$overload bad_sqlstate=$bad_sqlstate hangs=$hangs"

if [ "$hangs" -gt 0 ]; then
    finish HANG "$hangs/$N_SUBS subscribes hung under saturation (overload not bounded)"
elif [ "$bad_sqlstate" -gt 0 ]; then
    finish FAIL "$bad_sqlstate overload errors used an unexpected SQLSTATE (expected 53400)"
elif [ "$overload" -gt 0 ] || [ "$admitted" -gt 0 ]; then
    finish PASS "no hang; admitted=$admitted, bounded overload(53400)=$overload"
else
    finish FAIL "no subscribe completed and none hung (unexpected state)"
fi
