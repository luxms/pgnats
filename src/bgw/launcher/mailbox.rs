use std::collections::VecDeque;

use crate::bgw::pgrx_wrappers::shm_mq::{SendProgress, ShmMqSender};

/// Per-worker byte budget for the control mailbox. Sized comfortably above the
/// largest ring-admitted message (`MESSAGE_BUS_SIZE - HEADER_SIZE`) so a single
/// message is never rejected, while still bounding a wedged worker's queue.
pub const MAX_MAILBOX_BYTES_PER_WORKER: usize = 1 << 16;

/// Global byte budget across every worker mailbox.
pub const MAX_MAILBOX_BYTES_GLOBAL: usize = 1 << 20;

/// Per-worker message-count budget.
pub const MAX_MAILBOX_MESSAGES_PER_WORKER: usize = 1024;

/// Kind of control message carried on the per-worker mailbox. Callback payloads
/// do not travel on this queue (they are produced by the worker's NATS task).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlKind {
    Subscribe,
    Unsubscribe,
    Config,
    Shutdown,
}

/// A queued control message: a serialized `SubscriberMessage` plus metadata.
#[derive(Debug)]
pub struct QueuedControl {
    /// postcard-serialized message payload. `shm_mq_send` adds its own length
    /// prefix, so the payload is not manually framed here.
    pub payload: Vec<u8>,
    pub kind: ControlKind,
    pub seq: u64,
}

/// A control message currently being delivered in pieces. It is retried with
/// the exact same payload until it is fully written.
#[derive(Debug)]
pub struct PendingSend {
    pub payload: Vec<u8>,
    pub kind: ControlKind,
    pub seq: u64,
}

/// Result of a single nonblocking delivery attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryOutcome {
    /// A full frame was written and popped from the mailbox.
    Sent,
    /// The transport queue is full; the frame was promoted to `pending`.
    WouldBlock,
    /// The worker's queue was detached; the mailbox was cleared.
    Detached,
    /// The mailbox has nothing to send.
    Empty,
}

/// Ordered, bounded per-worker control mailbox.
#[derive(Debug, Default)]
pub struct WorkerMailbox {
    control: VecDeque<QueuedControl>,
    pending: Option<PendingSend>,
    bytes: usize,
}

impl WorkerMailbox {
    /// Number of queued messages (including one in flight).
    pub fn len(&self) -> usize {
        self.control.len() + usize::from(self.pending.is_some())
    }

    pub fn is_empty(&self) -> bool {
        self.control.is_empty() && self.pending.is_none()
    }

    /// Bytes currently budgeted to this mailbox (queued + in flight).
    pub fn byte_len(&self) -> usize {
        self.bytes
    }

    /// Append a control message, accounting its payload against the budget.
    pub fn push(&mut self, payload: Vec<u8>, kind: ControlKind, seq: u64) {
        self.bytes = self.bytes.saturating_add(payload.len());
        self.control.push_back(QueuedControl { payload, kind, seq });
    }

    /// Attempt one nonblocking send of the in-flight frame (or, failing that,
    /// the head of the control queue). On `WouldBlock` the frame is promoted to
    /// `pending` so it is retried unchanged; only a fully-written frame is
    /// popped, so messages are never silently dropped here.
    pub fn try_deliver(&mut self, sender: &mut ShmMqSender) -> DeliveryOutcome {
        let outcome = if let Some(pending) = &self.pending {
            sender.try_send_progress(&pending.payload)
        } else if let Some(head) = self.control.front() {
            sender.try_send_progress(&head.payload)
        } else {
            return DeliveryOutcome::Empty;
        };

        match outcome {
            Ok(SendProgress::Sent) => {
                self.record_sent();
                DeliveryOutcome::Sent
            }
            Ok(SendProgress::WouldBlock) => {
                self.promote_to_pending();
                DeliveryOutcome::WouldBlock
            }
            Ok(SendProgress::Detached) => {
                self.reset();
                DeliveryOutcome::Detached
            }
            Err(err) => {
                // An unexpected send error is not safely retryable (the queue's
                // internal partial state is unknown); log it and drop the frame
                // and partial state.
                crate::warn!(
                    "shm_mq send failed; dropping control frame: {err}"
                );
                self.reset();
                DeliveryOutcome::Detached
            }
        }
    }

    fn record_sent(&mut self) {
        if let Some(pending) = self.pending.take() {
            self.bytes = self.bytes.saturating_sub(pending.payload.len());
        } else if let Some(head) = self.control.pop_front() {
            self.bytes = self.bytes.saturating_sub(head.payload.len());
        }
    }

    fn promote_to_pending(&mut self) {
        if self.pending.is_none() {
            if let Some(head) = self.control.pop_front() {
                self.pending = Some(PendingSend {
                    payload: head.payload,
                    kind: head.kind,
                    seq: head.seq,
                });
            }
        }
    }

    fn reset(&mut self) {
        self.pending = None;
        self.control.clear();
        self.bytes = 0;
    }
}
