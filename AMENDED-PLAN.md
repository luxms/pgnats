# pgnats — amended remediation plan (resolves all findings)

This replaces the five-point proposal. It keeps its structure but closes the
gaps found in code review: partial-send semantics, `force_flush`, allocation
under the bus lock, worker-side blocking, the request-timeout finding, and
deterministic testing.

## Findings to close

| id | finding | class |
|---|---|---|
| A | Launcher holds `LAUNCHER_MESSAGE_BUS` across blocking `shm_mq_send(force_flush=true)`; callback re-enters `nats_subscribe` on the same lock | permanent 3-way deadlock |
| B | A slow callback makes every subscription call stall for its duration (launcher holds the lock across the flush-wait) | transient cluster-wide stall |
| C | Callback payloads use an unbounded `std::sync::mpsc`; a wedged worker grows without bound | memory exhaustion |
| D | `nats_request_*` accepts an attacker-controlled `Option<i32>` timeout (up to ~24 days) and blocks the backend in `rt.block_on` | availability |
| E | Worker `shm_mq` is created with `min(8192, shm_mq_minimum_size)`, i.e. an 8-byte usable ring | correctness / latent corruption |
| F | Backend enqueue retries `std::thread::sleep` without `CHECK_FOR_INTERRUPTS` | cancellation / statement_timeout |
| G | Ring `try_recv` trusts the framed length and allocates a `Vec` of that size; drain path allocates under the bus lock | OOM/panic under lock |
| H | Launcher restart loses messages already drained from the ingress ring; "submitted" is not durable | contract gap |
| I | Detached/terminated workers and blocking shutdown waits | lifecycle |
| J | Callback flood can starve control messages or deadlock a bounded consumer | starvation / deadlock |

## Invariants (enforced in review and tests)

1. **No LWLock held across a potentially blocking call.** No blocking
   `shm_mq_send` (`nowait=false`), `WaitLatch`, `pg_usleep`, SPI, or I/O while
   `LAUNCHER_MESSAGE_BUS` is held.
2. **No unbounded queue.** Every queue has a message/byte budget and an explicit
   overload policy; no silent drop of accepted commands.
3. **No wait while holding a lock.** Every retry checks interrupts and has a
   deadline.
4. **PostgreSQL SPI and `shm_mq` operations stay on the worker’s main thread.**
5. **Reentrant subscription is supported.** The worker-side submission path is
   nonblocking; it never sleeps or retries on the worker main thread.
6. **Per-worker ordering; control before callbacks; fair service across workers.**
7. **Accepted = delivered or explicitly failed.** No silent loss.
8. **PG15–18 compatible.** No SQL signature changes except documented error and
   timeout behavior.

---

## Phase 0 — Oracle and reproduction

- Disposable PG15–18 + NATS; external watchdog (`timeout`, `pg_terminate_backend`,
  cluster teardown trap).
- Reproduce A and B deterministically: the callback waits on a
  `pg_advisory_lock` released by the test (not `pg_sleep`); a committed second
  connection triggers the subscribe; poll `pg_stat_activity` wait events.
- The supplied Rust test is a sketch: `assert!(is_ok() || is_err())` is a
  tautology, and uncommitted `Spi::run` setup is invisible to another backend.
  Replace it with committed DDL, two connections, explicit synchronization, and
  an observable completion signal.

## Phase 1 — Bus lock scope and bounded drain (A, G)

- `process_launcher_bus` drains into a **preallocated launcher scratch arena**
  (fixed message slots + a byte arena sized to the ring’s max message), then
  **releases the lock** before decode/dispatch.
- Add `RingQueue::try_recv_into(&mut [u8])`:
  - validate the framed length against `CAPACITY - HEADER_SIZE` and the
    read/write bounds before copying;
  - copy into the caller’s buffer; never `vec![0u8; msg_len]`;
  - return a bounded error/`None` on a corrupted header.
- If the scratch is full, **stop draining and leave messages in the ring**
  (backpressure); never consume-then-drop an admitted message.
- Worker startup/shutdown, logging, `postcard::from_bytes`, and every IPC send
  happen outside the lock.
- Keep the ring queue’s `try_send` bounds check and add a corrupted-header unit
  test (test-only raw accessor).

## Phase 2 — Nonblocking per-worker delivery (A, B, I)

- Each worker gets a launcher-owned **control mailbox**: an ordered, bounded
  queue of serialized messages with a per-worker and global byte budget.
  Callback payloads do not travel on this queue (they are produced by the
  worker’s NATS task; see Phase 4).
- Delivery is **stateful and nonblocking**:
  - the public API is `shm_mq_send(nowait=true, force_flush=true)`;
    `shm_mq_send_bytes` is static in PostgreSQL (verified in 15/17);
  - retry the **same serialized payload** across `SHM_MQ_WOULD_BLOCK`; the
    queue's internal partial state (`mqh_partial_bytes` /
    `mqh_length_word_complete`) resumes; never change the payload/length;
  - `force_flush=true` is nonblocking (publish + `SetLatch`) and is needed so
    a single control message is visible; `force_flush` is not the blocker;
  - only pop after `SHM_MQ_SUCCESS`.
- Fair round-robin over workers with a max messages/bytes per iteration; skip a
  worker whose queue is full and serve the others.
- On `SHM_MQ_DETACHED`: drop the mailbox and partial state, mark the worker for
  restart, log/metric.
- Shutdown: periodic status checks with `WaitLatch`/deadline; no blocking
  `shm_mq_send`/flush; bound the shutdown wait.
- Backpressure: when the global/per-worker budget is exhausted, stop draining
  the ingress ring so backends get the Phase 3 overload error.
- Document that a launcher restart loses already-drained messages (H); the
  async contract is “submitted”, not durable.

## Phase 3 — Queue sizing, backpressure, and interruptible retries (E, F)

- `queue_size = max(requested, shm_mq_minimum_size)`, then checked arithmetic
  for `MAXALIGN(sizeof(shm_mq))`, DSM segment overhead, and the requested bytes;
  cap/error on overflow. Allocate the DSM segment with the same computed size.
  Replace the caller’s `min(8192, shm_mq_minimum_size)` with `max(...)` and a
  sensible requested size.
- Backend enqueue (`send_message_to_launcher_with_retry`):
  - serialize outside the lock;
  - `try_send` under a temporary guard, release, then wait;
  - `CHECK_FOR_INTERRUPTS()` and `WaitLatch`/backoff (no bare
    `std::thread::sleep`);
  - bounded deadline; return a clear overload error (documented SQLSTATE) if not
    admitted;
  - preserve async semantics: success = submitted.
- Ensure the ingress ring never silently discards accepted commands.

## Phase 4 — Worker callback/control buffering (C, J)

- Replace the unbounded callback `mpsc` with a **bounded** channel:
  - Core NATS: `try_send` + drop counter/metrics (at-most-once semantics);
  - JetStream: bounded buffer with ack/nak/backpressure or consumer pause;
  - never block the worker’s only consumer on `send`.
- Separate **control** (subscribe/unsubscribe/new-config/shutdown) from
  **callback payloads**; control is reliable and served before a bounded
  callback batch.
- Worker loop: drain/control first, then at most N callbacks or a time slice,
  then re-check control; SPI and `shm_mq` stay on the main thread.
- Worker-side reentrant `nats_subscribe`/`nats_unsubscribe`: use a nonblocking
  `try_send` to the launcher bus (or a dedicated control lane); on full, return
  an overload error to the callback. Never sleep/retry on the worker main
  thread; that is how the cycle would return.
- Keep async installation semantics; document that a reentrant subscribe is
  submitted, not installed before the callback returns.

## Phase 5 — Request API timeout (D)

- Clamp/validate `nats_request_*`’s `timeout` (`Option<i32>`):
  - reject `<= 0` or clamp to a documented max (default e.g. 60 s; make it a GUC
    such as `pgnats.request_timeout_max_ms`);
  - wrap `send_request` in `tokio::time::timeout` with the clamped deadline;
  - `CHECK_FOR_INTERRUPTS` before/after; document whether
    `statement_timeout`/`pg_cancel_backend` can interrupt the runtime wait;
  - return a bounded, clear error instead of blocking for days.
- Add tests for huge/negative/zero timeouts, a hung NATS server, and
  cancellation.

## Phase 6 — Ring queue hardening (G)

- `try_recv_into` as in Phase 1; no allocation, strict header validation.
- Keep `try_send`’s `CAPACITY < HEADER_SIZE` and length checks.
- Add corrupted-header, wrapped-record, and max-length tests; keep the F-004
  regression.

## Phase 7 — Observability and regression guards

- Log/metrics: ingress depth, per-worker mailbox depth/bytes, overload errors,
  callback drops, partial sends, detaches/restarts, request timeouts.
- Debug invariant: a `LauncherBusGuard`/thread-local flag; assert
  `!bus_lock_held()` inside `ShmMqSender::send*` so “no blocking send under the
  bus lock” is enforced, not just reviewed.
- Keep `pg_stat_activity` wait-event visibility (`pgnats_launcher_message_bus`,
  `MessageQueueSend`).

## Phase 8 — Deterministic regression and recovery matrix

Use committed setup, two connections, advisory-lock barriers, observable
completion, and an external watchdog. No `pg_sleep` as the primary
synchronization.

| test | passes when |
|---|---|
| Permanent PoC | completes or returns a bounded error within N seconds; no permanent wait |
| Transient slow callback + concurrent subscribe | unrelated DB/worker proceeds; caller returns within the deadline |
| Reentrant subscribe/unsubscribe inside a callback | callback completes; subscription installed asynchronously; no deadlock |
| Low-privileged publisher (USAGE only) | cannot block launcher/other DB |
| Saturation (N backends) | clear overload errors; admitted commands ordered |
| Partial send larger than transport queue | byte-identical, ordered, no duplication/loss |
| Worker kill / config change / NATS reconnect | launcher/queues recover; no hang |
| Callback flood | bounded RSS/heap; control processing resumes |
| `nats_request_*` huge timeout / cancel | bounded error, not a day-long hang |
| Corrupted ring header | no OOM/panic; handled/cleared |
| Existing security + worker tests, F-001..F-006 | still pass |
| PG15–18 | build **and** run the deadlock/partial-send/saturation tests |
| No-lock-under-send invariant | debug assertion/test passes |

Also add: queue-size arithmetic tests (0, 1, 63, 64, 8192, `usize::MAX`),
`statement_timeout`/cancel during backend retries, and a multi-database
fairness test.

## Phase 9 — Documentation and rollout

- Document: overload SQLSTATE/message; “submitted ≠ installed” and launcher
  restart loss; Core NATS drop behavior vs JetStream; the request timeout cap;
  PG15–18 support.
- Upgrade notes: internal DSM/mailbox changes, extension restart, SQL API
  unchanged.
- Keep implementation/evidence in the private advisory checkout; public
  disclosure and release publication remain separate.

## Finding → fix → test

| finding | fix | test |
|---|---|---|
| A deadlock | Phases 1 + 2 + 4 (release lock; nonblocking stateful delivery; nonblocking reentrancy) | deterministic PoC + reentrant callback |
| B transient stall | Phase 2 (no blocking send/flush under lock; per-worker mailboxes) | slow callback + concurrent subscribe |
| C unbounded mpsc | Phase 4 (bounded callback lane, metrics) | flood + RSS bound |
| D request timeout | Phase 5 (clamp + deadline + interrupts) | huge/negative timeout; cancel |
| E queue sizing | Phase 3 (`max`, checked arithmetic) | size matrix |
| F retry interrupts | Phase 3 (`CHECK_FOR_INTERRUPTS`, latch) | cancel/statement_timeout |
| G ring header/alloc | Phases 1 + 6 (`try_recv_into`, bounds) | corrupted header |
| H restart loss | Phase 2 doc + contract | restart/queued-command test |
| I detached/shutdown | Phase 2 (drop state, bounded waits) | worker kill/config/reconnect |
| J control starvation | Phases 2 + 4 (control lane, batches) | flood + control resume |

## Acceptance criteria

- The original PoC and its transient variant no longer produce a permanent wait
  under the external watchdog.
- No subscription API call holds `LAUNCHER_MESSAGE_BUS` across a blocking call
  (debug invariant).
- Callback flood memory is bounded; control messages still process.
- `nats_request_*` cannot exceed the documented timeout.
- All overloads are explicit errors; accepted commands keep order.
- The full test matrix passes on PG15–18, including F-001..F-006.
