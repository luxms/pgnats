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

// The shm_mq send wait event was renamed in PostgreSQL 16; pick the constant
// for the built major version so `pg_stat_activity` reports the right event.
#[cfg(feature = "pg15")]
const ENQUEUE_WAIT_EVENT: u32 = sys::WaitEventIPC::WAIT_EVENT_MQ_SEND;
#[cfg(not(feature = "pg15"))]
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

    /// Decode and dispatch every pending span. Stops (leaving the current and
    /// remaining spans buffered for the next cycle) when the dispatch reports
    /// an overload, so no admitted message is silently dropped.
    #[allow(clippy::indexing_slicing)]
    fn dispatch(&mut self, ctx: &mut LauncherContext, entry_point: &str) {
        let mut consumed = 0usize;

        for span in &self.spans {
            let raw = &self.bytes[span.start as usize..span.start as usize + span.len as usize];

            match postcard::from_bytes::<LauncherMessage>(raw) {
                Err(err) => {
                    warn!("Failed to decode launcher message: {}", err);
                    consumed += 1;
                }
                Ok(msg) => match ctx.dispatch_message(msg, entry_point) {
                    Ok(()) => consumed += 1,
                    Err(DispatchError::Overload) => break,
                    Err(DispatchError::Other(err)) => {
                        warn!("Failed to dispatch launcher message: {}", err);
                        consumed += 1;
                    }
                },
            }
        }

        self.compact(consumed);
    }

    /// Drop the first `consumed` spans and slide the rest to the front.
    #[allow(clippy::indexing_slicing)]
    fn compact(&mut self, consumed: usize) {
        if consumed == 0 {
            return;
        }

        if consumed >= self.spans.len() {
            self.spans.clear();
            self.used = 0;
            return;
        }

        let first = self.spans[consumed].start as usize;

        self.bytes.copy_within(first..self.used, 0);

        for span in &mut self.spans[consumed..] {
            span.start -= first as u32;
        }

        self.spans.drain(..consumed);
        self.used -= first;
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

    scratch.dispatch(ctx, entry_point);
}

/// Errors surfaced by the backend enqueue retry path.
#[derive(Debug)]
pub enum EnqueueError {
    /// The launcher message bus is full (overload). Maps to SQLSTATE 53400.
    Full,
    /// The deadline elapsed before the message could be admitted.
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
    let data = postcard::to_stdvec(&msg).map_err(|e| EnqueueError::Serialize(anyhow::Error::new(e)))?;

    let started = std::time::Instant::now();
    let mut attempt: u32 = 0;

    loop {
        // try_send under a temporary guard, released before any wait.
        let sent = { bus.exclusive().try_send(&data).is_ok() };
        if sent {
            return Ok(());
        }

        // An interrupt (query cancel / terminate) unwinds from here.
        pgrx::check_for_interrupts();

        let elapsed = started.elapsed();
        if elapsed >= deadline {
            return Err(EnqueueError::Timeout);
        }

        // Bounded exponential backoff, capped by the remaining deadline.
        let backoff_ms = 1u64 << attempt.min(6);
        let backoff = std::time::Duration::from_millis(backoff_ms);
        let wait = backoff.min(deadline.saturating_sub(elapsed));

        // SAFETY: `MyLatch` is the current backend's latch, valid in every
        // backend process; the wait is bounded and exits on postmaster death.
        unsafe {
            sys::WaitLatch(
                sys::MyLatch,
                (sys::WL_LATCH_SET | sys::WL_TIMEOUT | sys::WL_EXIT_ON_PM_DEATH) as i32,
                wait.as_millis() as i64,
                ENQUEUE_WAIT_EVENT,
            );
            sys::ResetLatch(sys::MyLatch);
        }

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
        Err(EnqueueError::Full) => {
            pgrx::ereport!(
                pgrx::PgLogLevel::ERROR,
                pgrx::PgSqlErrorCode::ERRCODE_CONFIGURATION_LIMIT_EXCEEDED,
                "pgnats launcher message bus is overloaded (SQLSTATE 53400); retry the operation"
            );
            // `ereport!(ERROR)` unwinds and never reaches this line.
            Err(anyhow::anyhow!("pgnats launcher message bus is overloaded"))
        }
        Err(EnqueueError::Timeout) => Err(anyhow::anyhow!(
            "timed out waiting to submit the launcher message"
        )),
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
