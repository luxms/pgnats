mod worker_entry;

pub mod context;
pub mod mailbox;
pub mod message;
pub mod pg_api;

use pgrx::{
    bgworkers::{BackgroundWorker, SignalWakeFlags},
    pg_sys as sys, PgLwLock,
};

use crate::{
    bgw::{
        launcher::{
            context::{DispatchError, LauncherContext},
            message::LauncherMessage,
            pg_api::fetch_database_oids,
        },
        ring_queue::{RingError, RingQueue, HEADER_SIZE},
        LAUNCHER_MESSAGE_BUS, SUBSCRIBER_ENTRY_POINT,
    },
    log, warn,
};

pub(super) const LAUNCHER_CTX: &str = "LAUNCHER";

// The shm_mq send wait event was renamed in PostgreSQL 17; pick the constant
// for the built major version so `pg_stat_activity` reports the right event.
#[cfg(any(feature = "pg15", feature = "pg16"))]
const ENQUEUE_WAIT_EVENT: u32 = sys::WaitEventIPC::WAIT_EVENT_MQ_SEND;
#[cfg(any(feature = "pg17", feature = "pg18"))]
const ENQUEUE_WAIT_EVENT: u32 = sys::WaitEventIPC::WAIT_EVENT_MESSAGE_QUEUE_SEND;

/// A bounded span into [`LauncherScratch`]'s byte arena.
#[derive(Clone, Copy)]
struct ScratchSpan {
    start: u32,
    len: u32,
}

/// A preallocated, allocation-free staging buffer for the launcher.
///
/// The launcher drains the ingress ring into `bytes` while holding
/// `LAUNCHER_MESSAGE_BUS`, then releases the lock and decodes/dispatches the
/// buffered spans. The arena is sized to the ring capacity, so a full ring
/// never overflows it. When the arena (or the span array) is full, draining
/// stops and the remaining messages stay in the ring (backpressure).
pub struct LauncherScratch<const N: usize> {
    bytes: Box<[u8; N]>,
    spans: Vec<ScratchSpan>,
    used: usize,
}

impl<const N: usize> LauncherScratch<N> {
    pub fn new() -> Self {
        // Reserve the maximum number of messages the ring can hold so `push`
        // below never reallocates while the lock is held.
        let max_spans = N / HEADER_SIZE;
        Self {
            bytes: Box::new([0u8; N]),
            spans: Vec::with_capacity(max_spans),
            used: 0,
        }
    }

    /// Drain messages from the ring into the scratch arena, allocation-free.
    /// Returns `true` if a corrupt header was encountered (and the ring was
    /// cleared). Stops early — leaving messages in the ring — when the scratch
    /// is full.
    #[allow(clippy::indexing_slicing)]
    fn drain_into(&mut self, queue: &mut RingQueue<N>) -> bool {
        let max_spans = N / HEADER_SIZE;
        let mut corrupt = false;

        loop {
            if self.spans.len() >= max_spans {
                break;
            }

            match queue.try_recv_into(&mut self.bytes[self.used..]) {
                Ok(Some(n)) => {
                    self.spans.push(ScratchSpan {
                        start: self.used as u32,
                        len: n as u32,
                    });
                    self.used += n;
                }
                Ok(None) => break,
                Err(RingError::Corrupt) => {
                    corrupt = true;
                    queue.clear();
                    break;
                }
                Err(RingError::TooSmall) => break,
            }
        }

        corrupt
    }

    /// Decode and dispatch every pending span.
    ///
    /// A `Defer(db_oid)` keeps the current span (and, to preserve order, every
    /// later *delivery* span for that same worker) buffered for the next cycle,
    /// while spans for other workers continue to be dispatched — so one full
    /// worker mailbox does not head-of-line block other databases. Lifecycle
    /// messages (`DbExtensionStatus`/`SubscriberExit`/`ForeignServerDropped`)
    /// are always dispatched, even for a deferred worker, so a pending worker
    /// can still register. A `Failed` error is logged and the span is consumed.
    #[allow(clippy::indexing_slicing)]
    fn dispatch<F>(&mut self, mut dispatch_fn: F)
    where
        F: FnMut(LauncherMessage) -> Result<(), DispatchError>,
    {
        let mut keep = vec![false; self.spans.len()];
        let mut blocked: std::collections::HashSet<u32> = std::collections::HashSet::new();

        for (i, span) in self.spans.iter().enumerate() {
            let raw = &self.bytes[span.start as usize..span.start as usize + span.len as usize];

            let msg = match postcard::from_bytes::<LauncherMessage>(raw) {
                Err(err) => {
                    warn!("Failed to decode launcher message: {}", err);
                    continue; // consume (drop a corrupt frame)
                }
                Ok(msg) => msg,
            };

            let db = msg.db_oid();

            // Skip (keep) a delivery control for a worker that was already
            // deferred this pass, preserving order. Lifecycle messages must
            // still run so a deferred (pending) worker can register.
            if !msg.is_lifecycle() && blocked.contains(&db) {
                keep[i] = true;
                continue;
            }

            match dispatch_fn(msg) {
                Ok(()) => {}
                Err(DispatchError::Defer(db_oid)) => {
                    keep[i] = true;
                    blocked.insert(db_oid);
                }
                Err(DispatchError::Failed(err)) => {
                    warn!("Failed to dispatch launcher message: {}", err);
                    // consume (explicitly dropped; the reason was logged)
                }
            }
        }

        self.compact_keep(&keep);
    }

    /// Compact the byte arena and span list in place, retaining only the kept
    /// spans in their original order (supporting non-prefix consumption).
    ///
    /// This never shrinks the span `Vec`'s capacity, so the next
    /// [`LauncherScratch::drain_into`] (which runs under `LAUNCHER_MESSAGE_BUS`)
    /// does not reallocate.
    #[allow(clippy::indexing_slicing)]
    fn compact_keep(&mut self, keep: &[bool]) {
        let mut write = 0usize;
        let mut new_used = 0usize;
        let len = self.spans.len();

        for i in 0..len {
            if !keep.get(i).copied().unwrap_or(false) {
                continue;
            }

            let span = self.spans[i];
            let start = span.start as usize;
            let span_len = span.len as usize;
            self.bytes.copy_within(start..start + span_len, new_used);
            self.spans[write] = ScratchSpan {
                start: new_used as u32,
                len: span.len,
            };
            new_used += span_len;
            write += 1;
        }

        self.spans.truncate(write);
        self.used = new_used;
    }
}

impl<const N: usize> Default for LauncherScratch<N> {
    fn default() -> Self {
        Self::new()
    }
}

#[pgrx::pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn background_worker_launcher_entry_point(_arg: pgrx::pg_sys::Datum) {
    if let Err(err) = background_worker_launcher_main(&LAUNCHER_MESSAGE_BUS, SUBSCRIBER_ENTRY_POINT)
    {
        warn!(
            context = LAUNCHER_CTX,
            "Launcher worker exited with error: {}", err
        );
    }
}

pub fn background_worker_launcher_main<const N: usize>(
    launcher_bus: &PgLwLock<RingQueue<N>>,
    subscriber_entry_point: &str,
) -> anyhow::Result<()> {
    BackgroundWorker::attach_signal_handlers(
        SignalWakeFlags::SIGHUP | SignalWakeFlags::SIGTERM | SignalWakeFlags::SIGCHLD,
    );
    BackgroundWorker::connect_worker_to_spi(None, None);

    let mut ctx = LauncherContext::default();
    let mut scratch = LauncherScratch::<N>::new();

    let database_oids = BackgroundWorker::transaction(fetch_database_oids);

    log!(
        context = LAUNCHER_CTX,
        "Launcher started. Found {} databases.",
        database_oids.len(),
    );

    add_subscribe_workers(&mut ctx, database_oids, subscriber_entry_point);

    while BackgroundWorker::wait_latch(Some(std::time::Duration::from_secs(1))) {
        ctx.process_terminated_workers();
        process_launcher_bus(launcher_bus, subscriber_entry_point, &mut ctx, &mut scratch);
        ctx.flush_mailboxes();
    }

    ctx.shutdown_all_workers();
    ctx.process_terminated_workers();

    log!(context = LAUNCHER_CTX, "Launcher worker stopped gracefully");

    Ok(())
}

/// Drain the ingress ring into the scratch arena under the lock, then release
/// the lock and decode/dispatch the buffered messages. No allocation, blocking,
/// logging, or worker start/shutdown happens while the lock is held.
pub fn process_launcher_bus<const N: usize>(
    queue: &PgLwLock<RingQueue<N>>,
    entry_point: &str,
    ctx: &mut LauncherContext,
    scratch: &mut LauncherScratch<N>,
) {
    let corrupt = {
        let mut guard = queue.exclusive();
        scratch.drain_into(&mut guard)
    };

    if corrupt {
        warn!(
            context = LAUNCHER_CTX,
            "Corrupt message header in launcher bus; ring cleared"
        );
    }

    scratch.dispatch(|msg| ctx.dispatch_message(msg, entry_point));
}

/// Errors surfaced by the backend enqueue retry path.
#[derive(Debug)]
pub enum EnqueueError {
    /// The launcher message bus is full (overload). Maps to SQLSTATE 53400.
    Full,
    /// Deprecated alias of [`EnqueueError::Full`]: `retry_loop` only returns
    /// `Full`, so this variant is never constructed. Kept for API compatibility
    /// and also mapped to SQLSTATE 53400 in `enqueue_result`.
    Timeout,
    /// Reserved for completeness; interrupts unwind via `check_for_interrupts`
    /// rather than being returned.
    Interrupted,
    /// Serialization failed before any lock was taken.
    Serialize(anyhow::Error),
}

pub fn send_message_to_launcher<const N: usize>(
    bus: &PgLwLock<RingQueue<N>>,
    msg: LauncherMessage,
) -> anyhow::Result<()> {
    let data = postcard::to_stdvec(&msg)?;

    bus.exclusive()
        .try_send(&data)
        .map_err(|_| anyhow::anyhow!("Failed to send to launcher message"))?;

    Ok(())
}

/// Serialize `msg` and admit it to the launcher message bus, retrying with
/// interrupt-aware, bounded backoff until `deadline` elapses.
///
/// The message is serialized *outside* the lock and each `try_send` runs under
/// a temporary guard that is released before any wait. Success means the
/// message was submitted (the async contract); the launcher may still be
/// delivering earlier messages.
pub fn send_message_to_launcher_with_retry<const N: usize>(
    bus: &PgLwLock<RingQueue<N>>,
    msg: LauncherMessage,
    deadline: std::time::Duration,
) -> Result<(), EnqueueError> {
    let data =
        postcard::to_stdvec(&msg).map_err(|e| EnqueueError::Serialize(anyhow::Error::new(e)))?;

    retry_loop(
        || bus.exclusive().try_send(&data).is_ok(),
        |wait_for| {
            // An interrupt (query cancel / terminate) unwinds from here.
            pgrx::check_for_interrupts();

            // SAFETY: `MyLatch` is the current backend's latch, valid in every
            // backend process; the wait is bounded and exits on postmaster death.
            unsafe {
                sys::WaitLatch(
                    sys::MyLatch,
                    (sys::WL_LATCH_SET | sys::WL_TIMEOUT | sys::WL_EXIT_ON_PM_DEATH) as i32,
                    wait_for.as_millis() as i64,
                    ENQUEUE_WAIT_EVENT,
                );
                sys::ResetLatch(sys::MyLatch);
            }
        },
        deadline,
    )
}

/// Serialize `msg` and attempt a single nonblocking admission to the launcher
/// message bus. Used by the worker-side reentrant subscribe/unsubscribe path:
/// it never sleeps or retries, so a full bus surfaces immediately as
/// [`EnqueueError::Full`] (SQLSTATE 53400 via [`enqueue_result`]).
pub fn send_message_to_launcher_nonblocking<const N: usize>(
    bus: &PgLwLock<RingQueue<N>>,
    msg: LauncherMessage,
) -> Result<(), EnqueueError> {
    let data =
        postcard::to_stdvec(&msg).map_err(|e| EnqueueError::Serialize(anyhow::Error::new(e)))?;

    match bus.exclusive().try_send(&data) {
        Ok(()) => Ok(()),
        Err(()) => Err(EnqueueError::Full),
    }
}

/// Pure retry core: call `try_send` until it succeeds or `deadline` elapses,
/// sleeping for a bounded, exponentially-increasing `wait` between attempts.
/// Returns `EnqueueError::Full` when the bus is still full at the deadline (the
/// overload case that surfaces as SQLSTATE 53400).
fn retry_loop(
    mut try_send: impl FnMut() -> bool,
    mut wait: impl FnMut(std::time::Duration),
    deadline: std::time::Duration,
) -> Result<(), EnqueueError> {
    let started = std::time::Instant::now();
    let mut attempt: u32 = 0;

    loop {
        if try_send() {
            return Ok(());
        }

        let elapsed = started.elapsed();
        if elapsed >= deadline {
            return Err(EnqueueError::Full);
        }

        let backoff_ms = 1u64 << attempt.min(6);
        let backoff = std::time::Duration::from_millis(backoff_ms);
        let wait_for = backoff.min(deadline - elapsed);

        wait(wait_for);
        attempt = attempt.saturating_add(1);
    }
}

/// Map an enqueue error to an `anyhow::Result`, raising a documented SQLSTATE
/// `53400` (`configuration_limit_exceeded`) for the overload case. Used by the
/// SQL-facing subscription APIs so callers get a clear, actionable error rather
/// than a generic failure.
pub fn enqueue_result(result: Result<(), EnqueueError>) -> anyhow::Result<()> {
    match result {
        Ok(()) => Ok(()),
        Err(EnqueueError::Full) | Err(EnqueueError::Timeout) => {
            pgrx::ereport!(
                pgrx::PgLogLevel::ERROR,
                pgrx::PgSqlErrorCode::ERRCODE_CONFIGURATION_LIMIT_EXCEEDED,
                "pgnats launcher message bus is overloaded (SQLSTATE 53400); retry the operation"
            );
            // `ereport!(ERROR)` unwinds and never reaches this line.
            Err(anyhow::anyhow!("pgnats launcher message bus is overloaded"))
        }
        Err(EnqueueError::Interrupted) => Err(anyhow::anyhow!(
            "interrupted while submitting the launcher message"
        )),
        Err(EnqueueError::Serialize(e)) => Err(e),
    }
}

fn add_subscribe_workers(
    ctx: &mut LauncherContext,
    oids: impl IntoIterator<Item = sys::Oid>,
    entry_point: &str,
) {
    for oid in oids {
        match ctx.start_subscribe_worker(oid.to_u32(), entry_point) {
            Ok(db_name) => {
                log!(
                    context = LAUNCHER_CTX,
                    "Trying to start background worker subscriber for '{}'",
                    db_name
                );
            }
            Err(err) => {
                warn!(
                    context = LAUNCHER_CTX,
                    "Got error for {:?} oid: {}", oid, err
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{retry_loop, EnqueueError};

    #[test]
    fn test_retry_loop_returns_full_on_deadline() {
        let mut waits = 0usize;
        let result = retry_loop(
            || false, // the bus stays full
            |_wait| waits += 1,
            std::time::Duration::from_millis(5),
        );
        assert!(matches!(result, Err(EnqueueError::Full)));
        assert!(waits > 0);
    }

    #[test]
    fn test_retry_loop_succeeds_when_space_available() {
        let mut attempts = 0usize;
        let result = retry_loop(
            || {
                attempts += 1;
                attempts >= 2 // succeeds on the 2nd attempt
            },
            |_wait| {},
            std::time::Duration::from_secs(1),
        );
        assert!(matches!(result, Ok(())));
        assert_eq!(attempts, 2);
    }

    #[test]
    fn test_overload_sqlstate_is_53400() {
        // `enqueue_result` raises ERRCODE_CONFIGURATION_LIMIT_EXCEEDED for the
        // overload cases; PostgreSQL encodes SQLSTATE 53400 as 0x40C5 == 16581.
        assert_eq!(
            pgrx::PgSqlErrorCode::ERRCODE_CONFIGURATION_LIMIT_EXCEEDED as i32,
            16581
        );
    }
}

// dispatch() reports malformed messages and failed deliveries through PostgreSQL
// logging. Its tests must run inside a backend; a standalone Linux test binary
// cannot resolve those backend symbols, even when the warning path is not taken.
#[cfg(any(test, feature = "pg_test"))]
#[pgrx::pg_schema]
mod launcher_dispatch_tests {
    use pgrx::pg_test;

    use super::LauncherScratch;
    use crate::bgw::{
        launcher::{context::DispatchError, message::LauncherMessage},
        ring_queue::RingQueue,
    };

    #[pg_test]
    fn test_dispatch_skips_blocked_worker_but_continues_others() {
        const CAP: usize = 1024;
        let mut queue = RingQueue::<CAP>::default();
        let messages = [
            LauncherMessage::Subscribe {
                extension_oid: 42,
                origin_xid: 1,
                db_oid: 1,
                subject: "s1".into(),
                fn_name: "f1".into(),
            },
            LauncherMessage::Subscribe {
                extension_oid: 42,
                origin_xid: 1,
                db_oid: 2,
                subject: "s2".into(),
                fn_name: "f2".into(),
            },
            LauncherMessage::Subscribe {
                extension_oid: 42,
                origin_xid: 1,
                db_oid: 1,
                subject: "s3".into(),
                fn_name: "f3".into(),
            },
        ];
        for msg in &messages {
            queue.try_send(&postcard::to_stdvec(msg).unwrap()).unwrap();
        }

        let mut scratch = LauncherScratch::<CAP>::new();
        assert!(!scratch.drain_into(&mut queue));
        assert_eq!(scratch.spans.len(), 3);

        // Worker 2's mailbox is full; worker 1 must still be served.
        let mut dispatched = Vec::new();
        scratch.dispatch(|msg| {
            let db = msg.db_oid();
            if db == 2 {
                Err(DispatchError::Defer(2))
            } else {
                dispatched.push(db);
                Ok(())
            }
        });

        // Both worker-1 messages were dispatched despite worker 2 blocking, and
        // only the worker-2 span remains (preserved, in order).
        assert_eq!(dispatched, vec![1, 1]);
        assert_eq!(scratch.spans.len(), 1);

        // Next pass: worker 2 has room; its deferred message is delivered intact.
        scratch.dispatch(|msg| {
            dispatched.push(msg.db_oid());
            Ok(())
        });
        assert_eq!(dispatched, vec![1, 1, 2]);
        assert_eq!(scratch.spans.len(), 0);
    }

    #[pg_test]
    fn test_compact_keep_preserves_span_capacity() {
        const CAP: usize = 1024;
        let max_spans = CAP / crate::bgw::ring_queue::HEADER_SIZE;

        let mut queue = RingQueue::<CAP>::default();
        let mut scratch = LauncherScratch::<CAP>::new();
        assert_eq!(scratch.spans.capacity(), max_spans);

        // Drain three messages, then defer db 2 (kept) and consume db 1 — a
        // non-prefix compaction that must not shrink the span capacity.
        for db in [1u32, 2, 1] {
            let msg = LauncherMessage::Subscribe {
                extension_oid: 42,
                origin_xid: 1,
                db_oid: db,
                subject: "s".into(),
                fn_name: "f".into(),
            };
            queue.try_send(&postcard::to_stdvec(&msg).unwrap()).unwrap();
        }
        assert!(!scratch.drain_into(&mut queue));
        assert_eq!(scratch.spans.len(), 3);

        scratch.dispatch(|msg| {
            if msg.db_oid() == 2 {
                Err(DispatchError::Defer(2))
            } else {
                Ok(())
            }
        });
        assert_eq!(scratch.spans.len(), 1);
        assert_eq!(
            scratch.spans.capacity(),
            max_spans,
            "compact_keep must not shrink the span capacity"
        );

        // Refill the ring and drain again: pushing must not reallocate.
        let mut sent = 0usize;
        for i in 0.. {
            let msg = LauncherMessage::Subscribe {
                extension_oid: 42,
                origin_xid: 1,
                db_oid: 1,
                subject: format!("s{i}"),
                fn_name: "f".into(),
            };
            if queue.try_send(&postcard::to_stdvec(&msg).unwrap()).is_err() {
                break;
            }
            sent += 1;
        }
        assert!(sent > 0);
        assert!(!scratch.drain_into(&mut queue));
        assert_eq!(
            scratch.spans.capacity(),
            max_spans,
            "drain must not reallocate under the lock"
        );
    }

    #[pg_test]
    fn test_dispatch_always_processes_lifecycle_after_defer() {
        use crate::bgw::launcher::message::ExtensionStatus;

        const CAP: usize = 1024;
        let mut queue = RingQueue::<CAP>::default();
        let subscribe = LauncherMessage::Subscribe {
            extension_oid: 42,
            origin_xid: 1,
            db_oid: 1,
            subject: "s".into(),
            fn_name: "f".into(),
        };
        let exist = LauncherMessage::DbExtensionStatus {
            db_oid: 1,
            status: ExtensionStatus::Exist,
        };
        queue
            .try_send(&postcard::to_stdvec(&subscribe).unwrap())
            .unwrap();
        queue
            .try_send(&postcard::to_stdvec(&exist).unwrap())
            .unwrap();

        let mut scratch = LauncherScratch::<CAP>::new();
        assert!(!scratch.drain_into(&mut queue));
        assert_eq!(scratch.spans.len(), 2);

        // First pass: Subscribe defers (worker still starting); the lifecycle
        // Exist message must still be dispatched so the worker can register.
        let mut events = Vec::new();
        scratch.dispatch(|msg| match &msg {
            LauncherMessage::Subscribe { .. } => {
                events.push("subscribe");
                Err(DispatchError::Defer(1))
            }
            LauncherMessage::DbExtensionStatus { .. } => {
                events.push("exist");
                Ok(())
            }
            _ => Ok(()),
        });
        assert_eq!(events, vec!["subscribe", "exist"]);
        assert_eq!(scratch.spans.len(), 1, "Subscribe must remain deferred");

        // Second pass: worker registered; the deferred subscribe is delivered.
        scratch.dispatch(|msg| {
            events.push("subscribe");
            let _ = msg;
            Ok(())
        });
        assert_eq!(events, vec!["subscribe", "exist", "subscribe"]);
        assert_eq!(scratch.spans.len(), 0);
    }
}
