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

# Ordered, byte-identical callback delivery.
PAY_A="$(printf 'A%.0s' $(seq 1 4096))"
PAY_B="$(printf 'B%.0s' $(seq 1 4096))"
psql_run -c "SELECT nats_publish_text('$SUBJ_A', '$PAY_A');" >/dev/null
sleep 1
psql_run -c "SELECT nats_publish_text('$SUBJ_B', '$PAY_B');" >/dev/null

# Poll for both rows; compare the escaped payload (bytea -> text).
declare -a rows
local_deadline=$(( $(date +%s) + DEADLINE ))
while [ "$(date +%s)" -lt "$local_deadline" ]; do
    mapfile -t rows < <(psql_q -c "SELECT encode(payload, 'escape') FROM public.received ORDER BY id;")
    if [ "${#rows[@]}" -ge 2 ]; then break; fi
    sleep 0.3
done

if [ "${#rows[@]}" -lt 2 ]; then
    dump_wait_events
    finish FAIL "callbacks did not fire for long subjects (received ${#rows[@]}/2)"
fi

# Byte-identical + order.
if [ "${rows[0]}" = "$PAY_A" ] && [ "${rows[1]}" = "$PAY_B" ]; then
    finish PASS "long-subject control delivered byte-identically and in order"
else
    finish FAIL "payload mismatch/order: expected [$PAY_A, $PAY_B], got [${rows[0]:0:16}..., ${rows[1]:0:16}...]"
fi
