# pgnats deadlock regression harness

Deterministic black-box regression tests for the `LAUNCHER_MESSAGE_BUS` deadlock
(GHSA-6prf-2g74-m883) and the surrounding availability findings (A–J in
`AMENDED-PLAN.md`). The harness drives the **compiled extension** through the
SQL API; it never links against the crate.

## Layout

```
tests/deadlock/
  README.md    this file
  run.sh       orchestrator: install, boot NATS, run each test, summarize
  lib.sh       shared helpers (cluster lifecycle, psql, barrier, watchdog,
               wait-event polling)
  tests/
    t00_build_identity.sh                    build-identity guard (preflight)
    t01_poc_deadlock.sh                     permanent PoC (finding A)
    t02_slow_callback_concurrent_subscribe.sh  transient stall (finding B)
    t03_unrelated_work_progress.sh          cross-database fairness (finding B,
                                             head-of-line)
    t04_queue_saturation.sh                 bounded overload, SQLSTATE 53400
                                             (findings E/F/G)
    t05_partial_send.sh                     oversized control message (finding E)
    t06_worker_kill_reconnect.sh            worker kill / reconnect (finding I)
    t07_callback_flood.sh                   bounded memory / control resumes (C/J)
    t08_request_timeout.sh                  nats_request_* timeout clamp (D)
    t09_missing_worker_subscribe.sh         no silent loss for a dead worker
    t10_callback_failure_rollback.sh        failed callback / commit rolled back
    t11_extension_recreate.sh               DROP/CREATE EXTENSION drops old subscriptions
    t12_extension_recreate_queued.sh        old queued subscribe cannot restore old state
    t13_extension_recreate_pending.sh       old queued payloads cannot reach new callbacks
    t14_extension_recreate_retry.sh         failed restoration retries after lock release
    t15_extension_recreate_transaction.sh   deferred controls handle commit/abort and broker change
src/pg_tests/queue_interface_tests.rs       #[pg_test] units for the frozen
                                            `try_recv_into` / `dsm_queue_size`
                                            interfaces (gated behind the
                                            `launcher-fix` feature)
```

## How it runs

Inside the builder image, with the target worktree bind-mounted at
`/work/pgnats` and the shared cargo cache at `/build/target`:

```bash
docker run --rm \
  -v /home/ddorofeev/<worktree>:/work/pgnats \
  -v /home/ddorofeev/pgnats-build/target:/build/target \
  -e CARGO_TARGET_DIR=/build/target \
  -e PGVER=17 \
  pgnats-builder:pg15pg17 \
  bash /work/pgnats/tests/deadlock/run.sh
```

`run.sh`:

1. `git config --global --add safe.directory` (git runs as root over the
   host-owned bind mount), then `cargo clean -p pgnats` (force crate rebuild;
   deps stay cached), then
   `cargo pgrx install --pg-config /usr/lib/postgresql/$PGVER/bin/pg_config \
   --no-default-features --features "pg$PGVER,kv,object_store,sub" --cargo=--locked`
2. boots a local `nats-server` (v2.11.4) on 127.0.0.1:4222;
3. runs each test in the default set (`t00` guard + in-pilot `t01..t06`, `t09`)
   in a **fresh disposable cluster** (initdb + `shared_preload_libraries='pgnats'`
   + `max_worker_processes=32`), with an outer `timeout` so a hung harness
   fails loudly rather than silently.

### Build-identity guard (t00)

Because the shared `CARGO_TARGET_DIR` is reused across worktrees, cargo's
mtime-based freshness can reuse a stale (pre-fix) artifact. `run.sh` forces the
crate rebuild with `cargo clean -p pgnats`, and `t00_build_identity.sh` then
queries the installed `pgnats_version().short_commit` and compares it to the
worktree `HEAD` (or `EXPECT_COMMIT`), failing the run loudly on mismatch. It
SKIPs when git metadata is unavailable in the container and no `EXPECT_COMMIT`
is set (e.g. a linked-worktree bind mount that does not expose the shared
`.git`), or when `SKIP_INSTALL=1`.

Env knobs: `PGVER` (15|17), `SKIP_INSTALL`, `TESTS` (glob), `EXPECT_COMMIT`,
`WATCHDOG_SECS`, `PER_TEST_TIMEOUT`, `SUBJECT_LEN`, `FLOOD`, `DEADLINE`.

## Design rules (do not weaken)

- **No `pg_sleep` as primary synchronization.** The callback waits on a
  `pg_advisory_lock` barrier held by the driver; a background "locker" psql
  holds the lock and releases it when the driver commits a row to
  `public.release_flags`. This reproduces the deadlock without timing races.
- **Observable completion, not `is_ok() || is_err()`.** Assertions poll
  `pg_stat_activity` wait events (`pgnats_launcher_message_bus`,
  `MessageQueueSend`, `advisory`) and verify effects (catalog rows, SQLSTATE,
  received payloads), never a tautological Rust result.
- **External watchdog.** Every blocking step runs under `timeout`; the whole
  test runs under an outer `timeout`.

## Result statuses

| status | meaning |
|---|---|
| `PASS` | the fixed-branch invariant held (completion / bounded error / dispatch within deadline) |
| `HANG` | the watchdog fired — a permanent/transient wait reproduced |
| `BOUNDED_ERROR` | the call completed with an error, within the deadline |
| `FAIL` | an assertion failed (wrong bytes, missing row, wrong SQLSTATE, ordering, …) |
| `ERROR` / `HARNESS_HANG` | harness/setup problem, or the test itself hung |

## Expected results

The pilot `fix/launcher` branch implements Phases 1–3 (bus-lock scope, partial
send, per-worker mailbox, enqueue/overload, queue sizing). Phases 4 (callback/
control buffering) and 5 (request-timeout clamp) are **not** in this pilot.

| test | pre-fix v2.1.0 | fix/launcher (pilot) |
|---|---|---|
| t00 build-identity guard | PASS / SKIP (git metadata) | PASS (short_commit matches HEAD) |
| t01 permanent PoC | **HANG** (deadlock reproduced) | PASS / BOUNDED_ERROR |
| t02 slow callback + concurrent subscribe | **HANG** (transient stall) | PASS |
| t03 unrelated DB dispatched | **HANG** (cluster-wide stall) | PASS (control dispatched) |
| t04 saturation → SQLSTATE 53400 | **HANG** (enqueue blocks on bus lock) | PASS (≥1 SQLSTATE 53400, no hang) |
| t05 oversized control message | PASS (slow stream; regression guard) | PASS |
| t06 worker kill + reconnect | recorded empirically | PASS |
| t09 missing-worker subscribe | **FAIL** (silently lost) | PASS (error or restart) |
| t07 callback flood | **HANG** (control starved) | PASS (control installed under flood; RSS bounded) |
| t08 request timeout | **HANG** (unbounded wait) | PASS (clamped to the GUC cap; bounded error) |
| queue_interface_tests (Rust) | not compiled (feature off) | PASS (after merge) |

`run.sh` asserts the *fixed* behavior and exits non-zero on any HANG/FAIL, so it
doubles as a regression gate on the fixed branch and a reproducer on pre-fix.
Each test branches on the launcher's wait state: if `MessageQueueSend` /
`pgnats_launcher_message_bus` appear (pre-fix) it reports the HANG; if they are
absent (fixed) it asserts the fixed outcome (completion / dispatch / 53400) and
passes. It never fails merely because the pre-fix wait state is absent.

The **default `TESTS` is the full set** (`t00..t15`), including the Phase 4/5
tests (`t07`, `t08`), callback rollback (`t10`), and extension recreation
(`t11`–`t15`). Override `TESTS` to run a subset:

```bash
-e TESTS='/work/pgnats/tests/deadlock/tests/t*.sh'
```

## Partial-send semantics (corrected)

Verified against PostgreSQL REL_17_STABLE `shm_mq.c`: `shm_mq_send_bytes` is
**static**; the public resumable API is `shm_mq_send(mqh, nbytes, data,
nowait, force_flush)`. On `SHM_MQ_WOULD_BLOCK` the caller retries the **exact
same payload** (internal `mqh_partial_bytes`/`mqh_length_word_complete` state
resumes; there is no byte-offset API), and `force_flush=true` is nonblocking
(publishes bytes + sets the receiver latch). The launcher must use
`nowait=true` for the delivery path. t05 asserts byte-identical, ordered
delivery of a control message larger than the ~8-byte ring; the launcher
branch's own unit tests cover the WOULD_BLOCK retry loop.

## Validation record (pre-fix v2.1.0)

See `VALIDATION.md` for exact commands and observed output.

## What to re-run after the fix/launcher branch is merged

1. Point `run.sh` at the merged worktree and confirm the **in-pilot set**
   (`t01..t06`, `t09`) all PASS on PG17 and PG15.
2. Run the Rust queue-interface units:
   ```bash
   cargo pgrx test pg17 --no-default-features --features pg17,kv,object_store,sub,launcher-fix
   ```
3. t04 requires the launcher branch's `EnqueueError::Full` → SQLSTATE 53400 and
   must observe at least one 53400 with no hang; on pre-fix it only reproduces
   the hang. t03/t09 require the head-of-line / no-silent-loss amendments. t05
   is a regression guard that may already PASS pre-fix.
4. Phases 4/5 landed; `t07`/`t08` are in the default set and PASS on the
   completed branch (pre-fix v2.1.0 still HANGs).
5. If the launcher branch renamed `RingError` or moved `dsm_queue_size`, adjust
   `queue_interface_tests.rs` (it deliberately only depends on the method name
   and return shape, not the error type).
