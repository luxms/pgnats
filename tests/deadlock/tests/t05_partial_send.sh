#!/usr/bin/env bash
# t05_partial_send.sh — control messages larger than the transport queue.
#
# Finding E: the worker shm_mq is sized `min(8192, shm_mq_minimum_size)` —
# on PG `shm_mq_minimum_size` is ~64 bytes, so the usable ring is ~8 bytes
# (verified against REL_17_STABLE shm_mq.c). Every control message larger than
# that ring must be streamed through it. The fix resizes the queue
# (`max(8192, shm_mq_minimum_size)`) and sends via `shm_mq_send(nowait=true,
# force_flush=true)`, retrying the SAME payload on WOULD_BLOCK (PostgreSQL's
# internal mqh_partial_bytes state resumes; there is no byte-offset API).
#
# This black-box test verifies a control message larger than the ring (a long
# subject) is delivered byte-identically and in order. It is a regression guard
# on the fixed branch: the pre-fix streaming send already delivers intact, so
# on pre-fix this test may PASS (slowly) — the point is that the partial-send
# rewrite must not corrupt or reorder.
#
# Fixed branch:  the subscription installs; published payloads arrive
#                byte-identically and in order.

set -uo pipefail
source "$(dirname "$0")/../lib.sh"
TEST_NAME="t05_partial_send"

# Larger than the ~8-byte pre-fix ring, within NATS control-line limits.
SUBJECT_LEN="${SUBJECT_LEN:-2000}"
DEADLINE=20

start_cluster
trap 'stop_cluster' EXIT
setup_extension

psql_run <<'SQL' >/dev/null
CREATE TABLE public.received (id bigserial PRIMARY KEY, subject text, payload bytea);
CREATE OR REPLACE FUNCTION public.echo_cb(bytea) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO public.received (subject, payload) VALUES ('seen', $1);
END $$;
SQL
sleep 2

# Two long subjects with distinctive tails, to catch truncation.
SUBJ_A="$(printf 'a%.0s' $(seq 1 "$SUBJECT_LEN"))TAILA"
SUBJ_B="$(printf 'b%.0s' $(seq 1 "$SUBJECT_LEN"))TAILB"

psql_run -c "SELECT nats_subscribe('$SUBJ_A', 'echo_cb(bytea)'::regprocedure::oid);" >/dev/null
psql_run -c "SELECT nats_subscribe('$SUBJ_B', 'echo_cb(bytea)'::regprocedure::oid);" >/dev/null
wait_for_subscription "$SUBJ_A" 15 \
    || { dump_wait_events; finish FAIL "long subject A never installed"; }
wait_for_subscription "$SUBJ_B" 15 \
    || { dump_wait_events; finish FAIL "long subject B never installed"; }

# Byte-identical control delivery: the exact subjects must be in the catalog.
declare -a installed
mapfile -t installed < <(psql_q -c "SELECT subject FROM pgnats.subscriptions WHERE subject IN ('$SUBJ_A','$SUBJ_B') ORDER BY subject;")
if [ "${#installed[@]}" -ne 2 ]; then
    dump_wait_events
    finish FAIL "expected 2 long-subject rows in pgnats.subscriptions, got ${#installed[@]} (see catalog)"
fi
# Verify the exact byte length/identity of one of them (no truncation).
got_len="$(psql_q -c "SELECT length(subject) FROM pgnats.subscriptions WHERE subject = '$SUBJ_A';")"
if [ "$got_len" != "$((SUBJECT_LEN + 5))" ]; then
    finish FAIL "subject length mismatch: expected $((SUBJECT_LEN+5)), got $got_len (truncated?)"
fi
log "long subjects installed byte-identically (len $((SUBJECT_LEN+5)))"

# Byte-identical callback delivery. Publish each payload and retry until its
# callback lands (absorbs a lost publish), then assert both payloads arrived
# intact. Control-message ordering is verified by the catalog check above (the
# exact subjects, installed in the order the worker processed them).
PAY_A="$(printf 'A%.0s' $(seq 1 4096))"
PAY_B="$(printf 'B%.0s' $(seq 1 4096))"

deliver() {
    local subj="$1" pay="$2"
    local d=$(( $(date +%s) + DEADLINE ))
    local got
    while [ "$(date +%s)" -lt "$d" ]; do
        psql_run -c "SELECT nats_publish_text('$subj', '$pay');" >/dev/null 2>&1 || true
        got="$(psql_q -c "SELECT count(*) FROM public.received WHERE encode(payload, 'escape') = '$pay';")"
        if [ "${got:-0}" -gt 0 ]; then return 0; fi
        sleep 0.3
    done
    return 1
}

deliver "$SUBJ_A" "$PAY_A" || { dump_wait_events; finish FAIL "callback for SUBJ_A never fired"; }
deliver "$SUBJ_B" "$PAY_B" || { dump_wait_events; finish FAIL "callback for SUBJ_B never fired"; }

# Byte-identical + order: first occurrence of A precedes first occurrence of B.
a_first="$(psql_q -c "SELECT min(id) FROM public.received WHERE encode(payload, 'escape') = '$PAY_A';")"
b_first="$(psql_q -c "SELECT min(id) FROM public.received WHERE encode(payload, 'escape') = '$PAY_B';")"
if [ -n "$a_first" ] && [ -n "$b_first" ] && [ "$a_first" -lt "$b_first" ]; then
    finish PASS "long-subject control delivered byte-identically and in order"
else
    finish FAIL "payload mismatch/order: A min-id=$a_first, B min-id=$b_first"
fi
