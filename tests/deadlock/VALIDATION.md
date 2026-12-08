# Harness validation — pre-fix v2.1.0 and fixed main

Pre-fix target worktree: `/home/ddorofeev/pgnats-ghsa-tests` (branch
`fix/tests`, base v2.1.0). Fixed target: `/home/ddorofeev/pgnats-ghsa-6prf-2g74-m883`
(branch `advisory-fix-1`, `29269c9`), run with this harness's `tests/deadlock/`
overlaid. Builder image `pgnats-builder:pg15pg17` (PG 15.20 / 17.12, cargo-pgrx
0.20.1, NATS 2.11.4). Shared target dir `/home/ddorofeev/pgnats-build/target`.

## Exact commands

Install + run the whole suite (one disposable cluster per test, shared NATS):

```bash
docker run --rm \
  -v /home/ddorofeev/pgnats-ghsa-tests:/work/pgnats \
  -v /home/ddorofeev/pgnats-build/target:/build/target \
  -e CARGO_TARGET_DIR=/build/target \
  -e PGVER=17 \
  pgnats-builder:pg15pg17 \
  bash /work/pgnats/tests/deadlock/run.sh
```

Run a single test:

```bash
docker run --rm \
  -v /home/ddorofeev/pgnats-ghsa-tests:/work/pgnats \
  -v /home/ddorofeev/pgnats-build/target:/build/target \
  -e CARGO_TARGET_DIR=/build/target \
  -e PGVER=17 \
  -e TESTS='/work/pgnats/tests/deadlock/tests/t01_poc_deadlock.sh' \
  pgnats-builder:pg15pg17 \
  bash /work/pgnats/tests/deadlock/run.sh
```

`run.sh` performs the exact `cargo pgrx install` from the worktree:

```
cargo pgrx install \
  --pg-config /usr/lib/postgresql/$PGVER/bin/pg_config \
  --no-default-features --features "pg$PGVER,kv,object_store,sub" \
  --cargo=--locked
```

## Results — pre-fix v2.1.0, PG17

| test | result | notes |
|---|---|---|
| t01 permanent PoC | **HANG** | worker `advisory` → `pgnats_launcher_message_bus`, launcher `MessageQueueSend`; final subscribe watchdog 124 |
| t02 slow callback + concurrent subscribe | **HANG** | concurrent subscribe stalled past 5s |
| t03 unrelated DB dispatched | **HANG** | second DB's subscribe stalled past 8s (cluster-wide) |
| t04 saturation → 53400 | **HANG** | large-subject `saturate()` blocked past the watchdog (first subscribe blocks on the bus lock) |
| t05 oversized control message | PASS | byte-identical, ordered (regression guard; pre-fix stream already delivers) |
| t06 worker kill + reconnect | PASS | launcher recovered; ALTER SERVER restarted a worker; callbacks flowed |
| t07 callback flood | **HANG** | control subscribe not installed within 15s |
| t08 request timeout | **HANG** | subscriber-never-replies + i32::MAX timeout blocked past 10s |
| t09 missing-worker subscribe | **FAIL** | returned OK but silently lost |

`run.sh` exits non-zero (ONE OR MORE TESTS FAILED / HUNG), as expected on
pre-fix. The default `TESTS` is the in-pilot set `t01..t06, t09`; `t07`/`t08`
are Phase 4/5 and are not run by default (still HANG on the pilot branch).

## Results — pre-fix v2.1.0, PG15

Identical to PG17:

| test | result |
|---|---|
| t01 | HANG |
| t02 | HANG |
| t03 | HANG |
| t04 | HANG |
| t05 | PASS |
| t06 | PASS |
| t07 | HANG |
| t08 | HANG |
| t09 | FAIL |

## Results — fixed main `advisory-fix-1` (`29269c9`), PG17

Run via overlay mount (fixed source + this harness's `tests/deadlock/`), which
also exercises the build-identity guard:

| test | result | notes |
|---|---|---|
| t00 build-identity guard | PASS | installed `short_commit` = `29269c9` |
| t01 permanent PoC | PASS | final subscribe completed within 10s |
| t02 slow callback + concurrent subscribe | PASS | concurrent subscribe returned within 5s |
| t03 unrelated DB dispatched | PASS | dispatched (installed) within 8s |
| t04 saturation → 53400 | PASS | 1 overload with SQLSTATE 53400 (admitted=56), no hang |
| t05 oversized control message | PASS | byte-identical, ordered |
| t06 worker kill + reconnect | PASS | launcher released lock; worker restarted; callbacks flowed |
| t09 missing-worker subscribe | PASS | launcher restarted the worker and installed the subscription |

`ALL TESTS PASS`. The build-identity guard confirmed the installed artifact was
rebuilt from the fixed source (not a stale pre-fix artifact from the shared
`CARGO_TARGET_DIR`).

## Key evidence (PG17, t01)

Observed `pg_stat_activity` wait events during the deterministic PoC:

```
pgnats_bgw_subscriber_1|Lock|advisory                    # callback on the barrier
pgnats_bgw_launcher|IPC|MessageQueueSend                 # flush-wait, bus lock held
pgnats_bgw_subscriber_1|LWLock|pgnats_launcher_message_bus # reentrant subscribe blocked
```

Final `SELECT nats_subscribe('perm.end', ...)` under `timeout 10` → exit 124.

## Blockers / notes

- `shm_mq_minimum_size` is ~64 bytes on PG15/17 (`MAXALIGN(offsetof(shm_mq,
  mq_ring)) + MAXIMUM_ALIGNOF`), so `min(8192, shm_mq_minimum_size)` yields an
  ~8-byte usable ring (confirmed against REL_17_STABLE `shm_mq.c`). Large
  control messages stream through it; the pre-fix path still delivers intact
  (t05 PASS), so the partial-send test is a regression guard, not a reproducer.
- t04's SQLSTATE 53400 assertion, t03's "dispatched" assertion, and t09's
  "no silent loss" assertion all require the launcher branch (`EnqueueError::
  Full` → 53400, head-of-line fix, no-silent-loss). On pre-fix they reproduce
  the hang / silent loss. t04 requires `overload > 0` with SQLSTATE **53400**
  (the test stops at the first 53400); it cannot pass vacuously on
  `admitted > 0`. Its runtime is bounded by `DEADLINE` (default 30s), which
  must exceed the launcher-branch enqueue deadline.
- t07 (callback flood → control starvation) and t08 (request-timeout clamp) are
  now in the default set: both PASS on the completed Phase 4/5 branch. Pre-fix
  they still fail — t07 HANGs (control starved); t08's negative-timeout branch
  HANGs and is reported FAIL because the pre-fix `SET pgnats.request_timeout_max_ms`
  errors before the huge-timeout request is issued.
- The Rust queue-interface units (`src/pg_tests/queue_interface_tests.rs`) do
  not compile on v2.1.0 (the `try_recv_into`/`dsm_queue_size` symbols are
  absent); they are gated behind the `launcher-fix` feature.

## Clean-target PG15 (final branch `62b035b`)

Fresh `CARGO_TARGET_DIR`, `PGVER=15`, build-identity guard active:

```
t00_build_identity PASS installed short_commit matches source (62b035b)
t01_poc_deadlock PASS final subscribe completed within 10s
t02_slow_callback_concurrent_subscribe PASS concurrent subscribe returned within 5s while callback still blocked
t03_unrelated_work_progress PASS unrelated database's subscribe was dispatched (installed) within 8s
t04_queue_saturation PASS no hang; observed 1 overload(s) with SQLSTATE 53400 (admitted=56)
t05_partial_send PASS long-subject control delivered byte-identically and in order
t06_worker_kill_reconnect PASS worker kill + config-change recovery: launcher released the lock, worker restarted, callbacks flow
t09_missing_worker_subscribe PASS launcher restarted the worker and installed the subscription
ALL TESTS PASS
```

## Full suite with Phase 4/5 (final branch)

Verified at `53a3d37` (Phase 4/5 merged + default suite) and re-run at the
final HEAD, whose only delta is documentation/comments (the channel-lane
comment and this file), so the compiled behavior is identical. Fresh private
`CARGO_TARGET_DIR` (`/home/ddorofeev/pgnats-build/target-full`), default
`TESTS` (full `t00..t09`), build-identity guard active.

### PG17

```
t00_build_identity PASS installed short_commit matches source (53a3d37)
t01_poc_deadlock PASS final subscribe completed within 10s
t02_slow_callback_concurrent_subscribe PASS concurrent subscribe returned within 5s while callback still blocked
t03_unrelated_work_progress PASS unrelated database's subscribe was dispatched (installed) within 8s
t04_queue_saturation PASS no hang; observed 1 overload(s) with SQLSTATE 53400 (admitted=56)
t05_partial_send PASS long-subject control delivered byte-identically and in order
t06_worker_kill_reconnect PASS worker kill + config-change recovery: launcher released the lock, worker restarted, callbacks flow
t07_callback_flood PASS control installed within 15s under 2000-callback flood; RSS growth 9128 kB <= 16384 kB
t08_request_timeout PASS huge/negative/zero timeouts all bounded within 10s
t09_missing_worker_subscribe PASS launcher restarted the worker and installed the subscription
ALL TESTS PASS
```

### PG15

```
t00_build_identity PASS installed short_commit matches source (53a3d37)
t01_poc_deadlock PASS final subscribe completed within 10s
t02_slow_callback_concurrent_subscribe PASS concurrent subscribe returned within 5s while callback still blocked
t03_unrelated_work_progress PASS unrelated database's subscribe was dispatched (installed) within 8s
t04_queue_saturation PASS no hang; observed 1 overload(s) with SQLSTATE 53400 (admitted=56)
t05_partial_send PASS long-subject control delivered byte-identically and in order
t06_worker_kill_reconnect PASS worker kill + config-change recovery: launcher released the lock, worker restarted, callbacks flow
t07_callback_flood PASS control installed within 15s under 2000-callback flood; RSS growth 8612 kB <= 16384 kB
t08_request_timeout PASS huge/negative/zero timeouts all bounded within 10s
t09_missing_worker_subscribe PASS launcher restarted the worker and installed the subscription
ALL TESTS PASS
```

Phase 4 (`c8bf622`, findings C/J): bounded callback lane
(`sync_channel(256)`, Core-NATS at-most-once with a drop counter), reliable
control lane served first, control-first worker loop with bounded callback
batches, and nonblocking reentrant subscribe/unsubscribe on the worker main
thread. Phase 5 (`c3c1084`, finding D): `pgnats.request_timeout_max_ms`
(default 60000 ms, `SUSET`), reject `<= 0` / clamp `> cap`, and
`tokio::time::timeout` around the reply wait.

## 2.2.0 release commit (`35288c5`)

Re-ran the full default suite after the version/changelog/migration commit on
the same private target. Both PG versions pass; the only later change is this
documentation section.

### PG17

```
t00_build_identity PASS installed short_commit matches source (35288c5)
t01_poc_deadlock PASS
t02_slow_callback_concurrent_subscribe PASS
t03_unrelated_work_progress PASS
t04_queue_saturation PASS (SQLSTATE 53400)
t05_partial_send PASS
t06_worker_kill_reconnect PASS
t07_callback_flood PASS (RSS growth 8632 kB <= 16384 kB)
t08_request_timeout PASS
t09_missing_worker_subscribe PASS
ALL TESTS PASS
```

### PG15

```
t00_build_identity PASS installed short_commit matches source (35288c5)
t01_poc_deadlock PASS
t02_slow_callback_concurrent_subscribe PASS
t03_unrelated_work_progress PASS
t04_queue_saturation PASS (SQLSTATE 53400)
t05_partial_send PASS
t06_worker_kill_reconnect PASS
t07_callback_flood PASS (RSS growth 8760 kB <= 16384 kB)
t08_request_timeout PASS
t09_missing_worker_subscribe PASS
ALL TESTS PASS
```

Upgrade path: `sql/pgnats--2.1.0--2.2.0.sql` is comment-only (no schema or
signature changes); older versions chain through the existing scripts.
