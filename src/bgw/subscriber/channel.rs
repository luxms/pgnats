//! Worker message lanes: a reliable control lane and a bounded, at-most-once
//! callback lane (findings C and J).
//!
//! The launcher delivers *control* messages (subscribe / unsubscribe /
//! new-config / shutdown) over the worker's `shm_mq`; the worker forwards them
//! onto the reliable `control` lane. NATS subscription tasks deliver *callback
//! payloads* onto the bounded `callback` lane. Keeping the two apart lets the
//! worker serve control before a bounded batch of callbacks, so a callback
//! flood cannot starve control (J), while the bounded callback lane bounds
//! memory under a slow or wedged worker (C).
//!
//! # Delivery guarantees
//!
//! - **Control** is reliable: `send_control` never blocks (the upstream
//!   launcher mailbox already bounds the control rate, so the unbounded lane
//!   cannot grow without bound) and never drops an admitted message.
//!   The worker intentionally ignores commands belonging to a replaced extension.
//! - **Callbacks** are Core-NATS at-most-once: `try_send_callback` returns
//!   `false` and increments the drop counter when the bounded lane is full;
//!   the message is discarded, never buffered without bound, and the
//!   subscription task is never blocked.

use std::sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    mpsc::{channel, sync_channel, Receiver, Sender, SyncSender, TryRecvError, TrySendError},
    Arc,
};

use super::message::InternalWorkerMessage;

/// Capacity of the bounded callback lane (pending messages).
///
/// Memory is bounded by `CALLBACK_CHANNEL_CAPACITY × (payload size + Arc /
/// subject overhead)`. When the lane is full an incoming callback is dropped
/// and counted; it is never buffered and never blocks the subscription task.
pub const CALLBACK_CHANNEL_CAPACITY: usize = 256;

/// Maximum callbacks processed before the worker re-checks the control lane.
pub const CALLBACK_BATCH_SIZE: usize = 64;

/// Maximum wall-clock time (ms) for one callback batch before re-checking
/// control, so a single slow callback cannot hold the control lane hostage.
pub const CALLBACK_BATCH_TIME_SLICE_MS: u64 = 50;

/// Maximum wall-clock time (ms) the worker spends servicing control + callbacks
/// per outer loop iteration, so periodic extension-status / migration checks
/// still run during a continuous callback flood.
pub const OUTER_SERVICE_BUDGET_MS: u64 = 250;

/// Shared counters for the worker message lanes.
#[derive(Debug, Default)]
pub struct WorkerMetrics {
    /// Callback payloads dropped because the bounded lane was full.
    dropped_callbacks: AtomicU64,
}

impl WorkerMetrics {
    fn record_drop(&self) {
        self.dropped_callbacks.fetch_add(1, Ordering::Relaxed);
    }

    /// Cumulative number of callback payloads dropped (at-most-once).
    pub fn dropped_callbacks(&self) -> u64 {
        self.dropped_callbacks.load(Ordering::Relaxed)
    }
}

/// Send half of the bounded callback lane. Tracks the current lane depth and
/// the drop counter so the worker can report queue depth without blocking.
#[derive(Clone)]
pub struct CallbackSender {
    inner: SyncSender<InternalWorkerMessage>,
    depth: Arc<AtomicUsize>,
    metrics: Arc<WorkerMetrics>,
}

impl CallbackSender {
    /// Try to enqueue a callback payload. When the bounded lane is full the
    /// message is dropped and counted (at-most-once). Returns `true` when
    /// enqueued. Never blocks.
    pub fn try_send(&self, msg: InternalWorkerMessage) -> bool {
        match self.inner.try_send(msg) {
            Ok(()) => {
                self.depth.fetch_add(1, Ordering::Relaxed);
                true
            }
            Err(TrySendError::Full(_)) => {
                self.metrics.record_drop();
                false
            }
            Err(TrySendError::Disconnected(_)) => false,
        }
    }
}

/// Receive half of the bounded callback lane, owned by the worker main loop.
pub struct CallbackReceiver {
    inner: Receiver<InternalWorkerMessage>,
    depth: Arc<AtomicUsize>,
}

impl CallbackReceiver {
    /// Nonblocking receive; decrements the tracked depth on success.
    pub fn try_recv(&self) -> Result<InternalWorkerMessage, TryRecvError> {
        match self.inner.try_recv() {
            Ok(msg) => {
                self.depth.fetch_sub(1, Ordering::Relaxed);
                Ok(msg)
            }
            Err(err) => Err(err),
        }
    }

    /// Current number of pending callback payloads.
    pub fn depth(&self) -> usize {
        self.depth.load(Ordering::Relaxed)
    }
}

/// Send halves of the worker message lanes, cloneable for the NATS tasks.
#[derive(Clone)]
pub struct WorkerChannels {
    control: Sender<InternalWorkerMessage>,
    callback: CallbackSender,
    metrics: Arc<WorkerMetrics>,
}

/// Receive halves, owned by the worker main loop.
pub struct WorkerReceivers {
    pub(super) control: Receiver<InternalWorkerMessage>,
    pub(super) callback: CallbackReceiver,
}

impl WorkerChannels {
    pub fn new() -> (Self, WorkerReceivers) {
        let (control_tx, control_rx) = channel();
        let (callback_tx, callback_rx) = sync_channel(CALLBACK_CHANNEL_CAPACITY);
        let metrics = Arc::new(WorkerMetrics::default());
        let depth = Arc::new(AtomicUsize::new(0));

        let callback = CallbackSender {
            inner: callback_tx,
            depth: depth.clone(),
            metrics: metrics.clone(),
        };

        (
            Self {
                control: control_tx,
                callback,
                metrics,
            },
            WorkerReceivers {
                control: control_rx,
                callback: CallbackReceiver {
                    inner: callback_rx,
                    depth,
                },
            },
        )
    }

    /// Enqueue a control message. Reliable and nonblocking.
    pub fn send_control(&self, msg: InternalWorkerMessage) {
        // Unbounded lane: `send` never blocks, and the lane is drained in full
        // every outer worker iteration. Its inputs are finite — the launcher's
        // shm_mq (bounded by the per-worker mailbox) and one UnsubscribeSubject
        // on a subscribe failure — so it cannot grow without bound. A hard
        // capacity would make control delivery fallible; reliability is why
        // this lane is unbounded.
        let _ = self.control.send(msg);
    }

    /// Try to enqueue a callback payload (at-most-once; drops on full).
    pub fn try_send_callback(&self, msg: InternalWorkerMessage) -> bool {
        self.callback.try_send(msg)
    }

    pub fn metrics(&self) -> &WorkerMetrics {
        &self.metrics
    }
}

impl WorkerReceivers {
    pub fn callback_depth(&self) -> usize {
        self.callback.depth()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::bgw::subscriber::message::InternalWorkerMessage;

    fn callback(subject: &str, data: &[u8]) -> InternalWorkerMessage {
        InternalWorkerMessage::CallbackCall {
            generation: 0,
            subject: Arc::from(subject),
            data: Arc::from(data),
        }
    }

    #[test]
    fn test_callback_lane_is_bounded_and_counts_drops() {
        let (tx, rx) = WorkerChannels::new();

        // Fill the bounded lane exactly.
        for _ in 0..CALLBACK_CHANNEL_CAPACITY {
            assert!(tx.try_send_callback(callback("s", &[1])));
        }
        assert_eq!(rx.callback_depth(), CALLBACK_CHANNEL_CAPACITY);

        // The next callback is dropped and counted, never blocking.
        assert!(!tx.try_send_callback(callback("s", &[2])));
        assert_eq!(tx.metrics().dropped_callbacks(), 1);

        // Draining makes room again and decrements the depth.
        assert!(rx.callback.try_recv().is_ok());
        assert_eq!(rx.callback_depth(), CALLBACK_CHANNEL_CAPACITY - 1);
        assert!(tx.try_send_callback(callback("s", &[3])));
    }

    #[test]
    fn test_control_lane_is_reliable() {
        let (tx, rx) = WorkerChannels::new();
        tx.send_control(InternalWorkerMessage::Subscribe {
            extension_oid: 1,
            register: true,
            subject: "sub".into(),
            fn_name: "fn".into(),
        });
        assert!(matches!(
            rx.control.try_recv(),
            Ok(InternalWorkerMessage::Subscribe { .. })
        ));
    }
}
