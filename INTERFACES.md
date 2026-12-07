# Pilot interfaces — frozen before parallel work

Branch: `fix/deadlock` in worktree `/home/ddorofeev/pgnats-fix` (base v2.1.0,
`81bcb50`). Local only; no push. This file is the contract between the pilot
agents; do not change it without the lead.

## Ownership

| owner | files |
|---|---|
| launcher/bus agent | `src/bgw/launcher/mod.rs`, `launcher/context.rs`, `src/bgw/pgrx_wrappers/shm_mq.rs`, `src/bgw/ring_queue.rs`, `src/api/nats.rs` (enqueue path), `src/bgw/mod.rs` (queue sizing) |
| test agent | new shell/driver tests + `src/pg_tests/` units that do not touch the launcher files |
| reviewer | read-only |
| lead | this file, branch merges, build/test loop |

## 1. Ring drain

```rust
impl<const CAPACITY: usize> RingQueue<CAPACITY> {
    /// Bounded, allocation-free receive.
    /// Validates the framed length and read/write bounds before copying.
    /// Returns Ok(None) when empty, Err(Corrupt) on an invalid header.
    pub fn try_recv_into(&mut self, out: &mut [u8])
        -> Result<Option<usize>, RingError>;
}
```

`process_launcher_bus` drains into a preallocated scratch arena; if the arena
is full it **stops** and leaves messages in the ring. It releases
`LAUNCHER_MESSAGE_BUS` before decoding/dispatching.

## 2. Partial send (launcher → worker)

```rust
pub enum SendProgress { Sent, WouldBlock, Detached }

impl ShmMqSender {
    /// `payload` = postcard-serialized SubscriberMessage. `shm_mq_send`
    /// adds its own length word. Retry the SAME payload until Sent.
    pub fn try_send_progress(&mut self, payload: &[u8])
        -> anyhow::Result<SendProgress>;
}
```

- Verified against PostgreSQL 15/17 `shm_mq.c`: `shm_mq_send_bytes` is
  **static**; the public API is
  `shm_mq_send(mqh, nbytes, data, nowait, force_flush)`.
- Use `nowait=true`; `force_flush=true` is nonblocking (publishes bytes and
  sets the receiver latch) and is required to make a single control message
  visible without waiting for 1/4 ring occupancy.
- On `SHM_MQ_WOULD_BLOCK`, retry the **exact same payload**; PostgreSQL's
  internal `mqh_partial_bytes` / `mqh_length_word_complete` state resumes. Do
  not change the length or payload between retries (it corrupts the queue).
- `SHM_MQ_DETACHED` → drop the mailbox and any in-flight state.

## 3. Per-worker mailbox

```rust
pub struct WorkerMailbox {
    control: VecDeque<QueuedControl>, // ordered, reliable
    pending: Option<PendingSend>,     // partial send state
    bytes: usize,                     // budgeted
}

pub struct QueuedControl {
    pub frame: Vec<u8>,        // length-prefixed serialized message
    pub kind: ControlKind,     // subscribe / unsubscribe / config / shutdown
    pub seq: u64,
}
```

- Control messages only; callback payloads are produced by the worker’s NATS
  task (Phase 4) and do not use this mailbox.
- Per-worker and global byte/message budgets; fair round-robin; skip a full
  mailbox and serve others.
- When the global budget is exhausted, stop draining the ingress ring so
  backends get the overload error.

## 4. Backend enqueue / overload

```rust
pub enum EnqueueError { Full, Timeout, Interrupted }

pub fn send_message_to_launcher_with_retry(
    bus: &PgLwLock<RingQueue<N>>,
    msg: LauncherMessage,
    deadline: std::time::Duration,
) -> Result<(), EnqueueError>;
```

- Serialize outside the lock.
- `try_send` under a temporary guard; release before waiting.
- `CHECK_FOR_INTERRUPTS()` + `WaitLatch`/bounded backoff; no bare
  `std::thread::sleep`.
- Clear SQL error/SQLSTATE on overload (documented; proposed `53400`).
- Preserve async semantics: success = submitted.

## 5. Queue sizing

```rust
pub fn dsm_queue_size(requested: usize) -> anyhow::Result<usize>;
```

- `size = max(requested, shm_mq_minimum_size)`;
- checked add of `MAXALIGN(size_of::<shm_mq>())` and DSM overhead;
- cap/error on overflow; the DSM allocation uses the same size.
- Replace the caller’s `min(8192, shm_mq_minimum_size)`.

## 6. Tests (pilot)

- Shell driver: two committed psql connections, advisory-lock barrier, external
  watchdog, PG17. No `pg_sleep` as the primary synchronization.
- Original PoC must complete or return a bounded error; no permanent wait.
- `#[pg_test]` only for single-backend units (ring receive, queue sizing).
- Assert observable completion, not `is_ok() || is_err()`.
- Partial-send test with a message larger than the transport queue.

## Build/test environment

- Lean builder `pgnats-builder:pg17` (PG17 + cargo-pgrx + NATS; no prebuilt
  target), bind-mounting `/home/ddorofeev/pgnats-fix` at `/work/pgnats`.
- Shared `CARGO_TARGET_DIR=/home/ddorofeev/pgnats-build/target`,
  `CARGO_PROFILE_DEV_DEBUG=0`; builds serialized by the test agent.
- PG15/16/18: CI (default) unless the disk budget increases.

## Open decisions

- Reclaim the 9.5 GB `vuln-pipeline-pgnats` image and 1.5 GB `~/.codex/packages`.
- Subagent model (default session model vs `deepseek-v4-pro`).
