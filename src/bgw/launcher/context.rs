use std::collections::{HashMap, VecDeque};

use pgrx::pg_sys as sys;

use crate::{
    bgw::{
        launcher::{
            mailbox::{
                ControlKind, DeliveryOutcome, MAX_MAILBOX_BYTES_GLOBAL,
                MAX_MAILBOX_BYTES_PER_WORKER, MAX_MAILBOX_MESSAGES_PER_WORKER,
            },
            worker_entry::{RunningState, TerminatedState, WorkerEntry},
        },
        subscriber::message::SubscriberMessage,
        DSM_SIZE,
    },
    config::Config,
    constants::{EXTENSION_NAME, FDW_EXTENSION_NAME},
    debug, log, warn,
};

/// Error surfaced while dispatching a drained launcher message.
#[derive(Debug)]
pub enum DispatchError {
    /// The message must be retried next cycle (kept in the scratch, in order).
    /// Carries the target database OID so the dispatcher can skip later spans
    /// for the same worker while still serving others. Covers a full mailbox
    /// and a worker that is still starting.
    Defer(u32),
    /// The message can never be delivered; the caller logs an explicit failure
    /// and drops it.
    Failed(anyhow::Error),
}

/// Ordered, byte-bounded queue of serialized controls awaiting a worker that
/// does not exist yet (or is still starting).
#[derive(Default)]
struct PendingQueue {
    queue: VecDeque<(Vec<u8>, ControlKind)>,
    bytes: usize,
}

#[derive(Default)]
pub struct LauncherContext {
    pending_workers: HashMap<u32, WorkerEntry<RunningState>>,
    workers: HashMap<u32, WorkerEntry<RunningState>>,
    terminated_workers: HashMap<u32, WorkerEntry<TerminatedState>>,
    /// Serialized control messages queued for a worker that does not exist yet
    /// (or is still starting). Flushed into the worker's mailbox when it
    /// registers. Ordered per database and bounded by count and bytes.
    pending_controls: HashMap<u32, PendingQueue>,
    counter: usize,
    seq: u64,
}

impl LauncherContext {
    pub fn process_terminated_workers(&mut self) {
        for (_, v) in self.terminated_workers.drain() {
            let _ = v.wait_for_shutdown(); // ignore error
        }
    }

    pub fn register_worker(&mut self, db_oid: u32) {
        if let Some(worker) = self.pending_workers.remove(&db_oid) {
            let _ = self.workers.insert(db_oid, worker);
            // Deliver any controls queued while the worker was starting.
            self.flush_pending_controls(db_oid);
        }
    }

    /// Deliver queued control messages to workers, nonblocking and fairly.
    ///
    /// First flushes any per-database pending controls into the mailboxes, then
    /// runs a bounded round-robin delivery: every worker gets at most one send
    /// per round, for a fixed number of rounds. A worker whose transport queue
    /// is full (`WouldBlock`) keeps its frame pending and is skipped; others are
    /// still served. A detached worker has its mailbox dropped and is shut down.
    pub fn flush_mailboxes(&mut self) {
        self.flush_pending_controls_all();

        // Fairness bound: at most this many rounds per flush (the flush runs
        // every launcher loop iteration, ~1s).
        const MAX_ROUNDS: usize = 8;

        let mut detached = Vec::new();

        'rounds: for _ in 0..MAX_ROUNDS {
            let mut any_progress = false;
            for entry in self.workers.values_mut() {
                if entry.mailbox.is_empty() {
                    continue;
                }
                match entry.mailbox.try_deliver(&mut entry.sender) {
                    DeliveryOutcome::Sent => any_progress = true,
                    DeliveryOutcome::WouldBlock => {
                        // Transport queue is full; skip to the next worker.
                    }
                    DeliveryOutcome::Detached => {
                        detached.push(entry.oid.to_u32());
                        any_progress = true;
                    }
                    DeliveryOutcome::Empty => {}
                }
            }
            if !any_progress {
                break 'rounds;
            }
        }

        for oid in detached {
            warn!(
                context = "LAUNCHER",
                "Subscriber worker (db_oid {oid}) shm_mq detached; shutting it down"
            );
            self.shutdown_worker(oid);
        }
    }

    /// Route a single decoded launcher message. Returns `Err(Defer)` when a
    /// mailbox budget is exhausted so the caller can back off.
    pub fn dispatch_message(
        &mut self,
        msg: crate::bgw::launcher::message::LauncherMessage,
        entry_point: &str,
    ) -> Result<(), DispatchError> {
        use crate::bgw::launcher::message::{ExtensionStatus, LauncherMessage};

        match msg {
            LauncherMessage::DbExtensionStatus { db_oid, status } => match status {
                ExtensionStatus::Exist => {
                    log!(
                        context = "LAUNCHER",
                        "Extension '{}' is present in database '{}'",
                        EXTENSION_NAME,
                        db_oid
                    );
                    self.register_worker(db_oid);
                }
                ExtensionStatus::NoExtension => {
                    log!(
                        context = "LAUNCHER",
                        "Extension '{}' not found in database '{}'; worker shut down",
                        EXTENSION_NAME,
                        db_oid
                    );
                    self.shutdown_worker(db_oid);
                }
                ExtensionStatus::NoForeignServer => {
                    log!(
                        context = "LAUNCHER",
                        "Foreign server '{}' not found in database '{}'; worker shut down",
                        FDW_EXTENSION_NAME,
                        db_oid
                    );
                    self.shutdown_worker(db_oid);
                }
            },
            LauncherMessage::NewConfig {
                db_oid,
                extension_oid,
                origin_xid,
                config,
            } => {
                match self.handle_new_config_message(
                    db_oid,
                    extension_oid,
                    origin_xid,
                    config,
                    entry_point,
                )? {
                    Some(db_name) => {
                        log!(
                            context = "LAUNCHER",
                            "Trying to start background worker subscriber for '{}'",
                            db_name
                        );
                    }
                    None => {
                        debug!(
                            context = "LAUNCHER",
                            "Updated configuration for existing database worker (OID: {})", db_oid
                        );
                    }
                }
            }
            LauncherMessage::Subscribe {
                db_oid,
                extension_oid,
                origin_xid,
                subject,
                fn_name,
            } => {
                self.handle_subscribe_message(
                    db_oid,
                    extension_oid,
                    origin_xid,
                    subject,
                    fn_name,
                    entry_point,
                )?;
                debug!(
                    context = "LAUNCHER",
                    "Registered subscription: db_oid={}", db_oid
                );
            }
            LauncherMessage::Unsubscribe {
                db_oid,
                extension_oid,
                origin_xid,
                subject,
                fn_name,
            } => {
                self.handle_unsubscribe_message(
                    db_oid,
                    extension_oid,
                    origin_xid,
                    subject,
                    fn_name,
                    entry_point,
                )?;
                debug!(
                    context = "LAUNCHER",
                    "Removed subscription: db_oid={}", db_oid
                );
            }
            LauncherMessage::SubscriberExit { db_oid, reason } => {
                match reason {
                    Ok(()) => {
                        debug!(
                            context = "LAUNCHER",
                            "Subscriber for db_oid {} exited normally (SIGTERM)", db_oid
                        );
                    }
                    Err(msg) => {
                        debug!(
                            context = "LAUNCHER",
                            "Subscriber for db_oid {} exited with error: {}", db_oid, msg
                        );
                    }
                }

                self.handle_subscriber_exit_message(db_oid);
            }
            LauncherMessage::ForeignServerDropped { db_oid } => {
                debug!(
                    context = "LAUNCHER",
                    "Foreign server for database '{}' was dropped", db_oid
                );

                self.handle_foreign_server_dropped(db_oid);
            }
            #[cfg(any(test, feature = "pg_test"))]
            LauncherMessage::ChangeStatus { db_oid, master } => {
                self.enqueue_control(
                    db_oid,
                    SubscriberMessage::ChangeStatus { is_master: master },
                    ControlKind::Config,
                )?;
            }
        }

        Ok(())
    }

    pub fn handle_new_config_message(
        &mut self,
        db_oid: u32,
        extension_oid: u32,
        origin_xid: u64,
        config: Config,
        entry_point: &str,
    ) -> Result<Option<String>, DispatchError> {
        if self.workers.contains_key(&db_oid) {
            self.enqueue_control(
                db_oid,
                SubscriberMessage::NewConfig {
                    extension_oid,
                    origin_xid,
                    config,
                },
                ControlKind::Config,
            )?;

            Ok(None)
        } else if !self.pending_workers.contains_key(&db_oid) {
            let db_name = self
                .start_subscribe_worker(db_oid, entry_point)
                .map_err(DispatchError::Failed)?;

            Ok(Some(db_name))
        } else {
            Ok(None)
        }
    }

    pub fn handle_subscribe_message(
        &mut self,
        db_oid: u32,
        extension_oid: u32,
        origin_xid: u64,
        subject: String,
        fn_name: String,
        entry_point: &str,
    ) -> Result<(), DispatchError> {
        self.enqueue_control_for(
            db_oid,
            SubscriberMessage::Subscribe {
                extension_oid,
                origin_xid,
                subject,
                fn_name,
            },
            ControlKind::Subscribe,
            entry_point,
            true,
        )
    }

    pub fn handle_unsubscribe_message(
        &mut self,
        db_oid: u32,
        extension_oid: u32,
        origin_xid: u64,
        subject: String,
        fn_name: String,
        entry_point: &str,
    ) -> Result<(), DispatchError> {
        // A missing worker has nothing to unsubscribe; do not start one (a
        // `NoForeignServer` database would otherwise churn start→shutdown per
        // call).
        self.enqueue_control_for(
            db_oid,
            SubscriberMessage::Unsubscribe {
                extension_oid,
                origin_xid,
                subject,
                fn_name,
            },
            ControlKind::Unsubscribe,
            entry_point,
            false,
        )
    }

    pub fn handle_subscriber_exit_message(&mut self, db_oid: u32) {
        self.shutdown_worker(db_oid);
    }

    pub fn handle_foreign_server_dropped(&mut self, db_oid: u32) {
        self.shutdown_worker(db_oid);
    }

    #[cfg(any(test, feature = "pg_test"))]
    pub fn handle_change_status(
        &mut self,
        db_oid: u32,
        is_master: bool,
    ) -> Result<(), DispatchError> {
        self.enqueue_control(
            db_oid,
            SubscriberMessage::ChangeStatus { is_master },
            ControlKind::Config,
        )
    }

    pub fn start_subscribe_worker(
        &mut self,
        oid: u32,
        entry_point: &str,
    ) -> anyhow::Result<String> {
        let entry = WorkerEntry::start(
            sys::Oid::from_u32(oid),
            &format!("PGNats Background Worker Subscriber {}", self.counter),
            &format!("pgnats_bgw_subscriber_{}", self.counter),
            entry_point,
            DSM_SIZE,
        )?;
        self.counter += 1;
        let db_name = entry.db_name.clone();
        let _ = self.pending_workers.insert(oid, entry);

        Ok(db_name)
    }

    pub fn shutdown_worker(&mut self, db_oid: u32) {
        // Drop any controls queued for a worker that is going away, logging so
        // the loss is visible.
        if let Some(queue) = self.pending_controls.remove(&db_oid) {
            let dropped = queue.queue.len();
            if dropped > 0 {
                warn!(
                    context = "LAUNCHER",
                    "Dropping {dropped} pending control message(s) for database {db_oid} (worker shutting down)"
                );
            }
        }

        let Some(entry) = self
            .workers
            .remove(&db_oid)
            .or_else(|| self.pending_workers.remove(&db_oid))
        else {
            return;
        };

        self.shutdown_worker_entry(entry);
    }

    pub fn shutdown_all_workers(&mut self) {
        self.pending_controls.clear();

        for (_, v) in std::mem::take(&mut self.workers) {
            self.shutdown_worker_entry(v);
        }

        for (_, v) in std::mem::take(&mut self.pending_workers) {
            self.shutdown_worker_entry(v);
        }
    }

    pub fn shutdown_worker_entry(&mut self, entry: WorkerEntry<RunningState>) {
        let entry = entry.terminate();
        let _ = self.terminated_workers.insert(entry.oid.to_u32(), entry);
    }

    pub fn get_worker(&self, db_oid: u32) -> Option<&WorkerEntry<RunningState>> {
        self.workers.get(&db_oid)
    }

    /// Enqueue a control message, starting a worker for the target database if
    /// none exists and `start_if_missing` is set (the worker installs the
    /// subscription once it registers).
    ///
    /// - running worker → enqueue to its mailbox (or `Defer` if full);
    /// - worker still starting → queue in `pending_controls` (in order);
    /// - no worker + `start_if_missing` → start one, then queue;
    /// - no worker + `!start_if_missing` → no-op (nothing to deliver).
    ///
    /// Only `start_subscribe_worker` failure is terminal (`Failed`).
    fn enqueue_control_for(
        &mut self,
        db_oid: u32,
        msg: SubscriberMessage,
        kind: ControlKind,
        entry_point: &str,
        start_if_missing: bool,
    ) -> Result<(), DispatchError> {
        if self.workers.contains_key(&db_oid) {
            return self.enqueue_control(db_oid, msg, kind);
        }

        if self.pending_workers.contains_key(&db_oid) {
            return self.queue_pending_control(db_oid, msg, kind);
        }

        if !start_if_missing {
            return Ok(());
        }

        // No worker: start one, then queue the control for delivery once it
        // registers. A normal restart therefore installs the subscription.
        self.start_subscribe_worker(db_oid, entry_point)
            .map_err(DispatchError::Failed)?;
        self.queue_pending_control(db_oid, msg, kind)
    }

    /// Serialize and queue a control message for a worker that is not yet
    /// running. Bounded by message count and bytes (per-db and global); on
    /// overflow the message is deferred (backpressure), never dropped.
    fn queue_pending_control(
        &mut self,
        db_oid: u32,
        msg: SubscriberMessage,
        kind: ControlKind,
    ) -> Result<(), DispatchError> {
        let payload =
            postcard::to_stdvec(&msg).map_err(|e| DispatchError::Failed(anyhow::Error::new(e)))?;

        if payload.len() > MAX_MAILBOX_BYTES_PER_WORKER {
            return Err(DispatchError::Failed(anyhow::anyhow!(
                "control message of {} bytes exceeds per-worker mailbox budget",
                payload.len()
            )));
        }

        let global_pending: usize = self.pending_controls.values().map(|q| q.bytes).sum();
        let queue = self.pending_controls.entry(db_oid).or_default();

        let over_budget = queue.bytes.saturating_add(payload.len()) > MAX_MAILBOX_BYTES_PER_WORKER
            || global_pending.saturating_add(payload.len()) > MAX_MAILBOX_BYTES_GLOBAL
            || queue.queue.len() >= MAX_MAILBOX_MESSAGES_PER_WORKER;

        if over_budget {
            return Err(DispatchError::Defer(db_oid));
        }

        queue.bytes = queue.bytes.saturating_add(payload.len());
        queue.queue.push_back((payload, kind));

        Ok(())
    }

    /// Enqueue a serialized control message for a running worker, enforcing the
    /// per-worker and global byte budgets.
    fn enqueue_control(
        &mut self,
        db_oid: u32,
        msg: SubscriberMessage,
        kind: ControlKind,
    ) -> Result<(), DispatchError> {
        let payload =
            postcard::to_stdvec(&msg).map_err(|e| DispatchError::Failed(anyhow::Error::new(e)))?;

        // A single oversized message can never be admitted.
        if payload.len() > MAX_MAILBOX_BYTES_PER_WORKER {
            return Err(DispatchError::Failed(anyhow::anyhow!(
                "control message of {} bytes exceeds per-worker mailbox budget",
                payload.len()
            )));
        }

        self.enqueue_payload(db_oid, payload, kind)
    }

    /// Push a serialized payload into a running worker's mailbox, enforcing the
    /// per-worker and global byte budgets.
    fn enqueue_payload(
        &mut self,
        db_oid: u32,
        payload: Vec<u8>,
        kind: ControlKind,
    ) -> Result<(), DispatchError> {
        if !self.workers.contains_key(&db_oid) {
            return Err(DispatchError::Failed(anyhow::anyhow!(
                "no background worker for database {db_oid}"
            )));
        }

        if self.mailbox_over_budget(db_oid, payload.len()) {
            return Err(DispatchError::Defer(db_oid));
        }

        let entry = self.workers.get_mut(&db_oid).ok_or_else(|| {
            DispatchError::Failed(anyhow::anyhow!(
                "no background worker for database {db_oid}"
            ))
        })?;
        let seq = self.seq;
        self.seq = self.seq.saturating_add(1);
        entry.mailbox.push(payload, kind, seq);

        Ok(())
    }

    /// Whether pushing `len` bytes to `db_oid`'s mailbox would exceed the
    /// per-worker or global budget (or the worker is absent).
    fn mailbox_over_budget(&self, db_oid: u32, len: usize) -> bool {
        let global_bytes: usize = self.workers.values().map(|e| e.mailbox.byte_len()).sum();
        match self.workers.get(&db_oid) {
            Some(entry) => {
                entry.mailbox.byte_len().saturating_add(len) > MAX_MAILBOX_BYTES_PER_WORKER
                    || global_bytes.saturating_add(len) > MAX_MAILBOX_BYTES_GLOBAL
                    || entry.mailbox.len() >= MAX_MAILBOX_MESSAGES_PER_WORKER
            }
            None => true,
        }
    }

    /// Flush the pending controls of every registered worker into its mailbox.
    fn flush_pending_controls_all(&mut self) {
        let oids: Vec<u32> = self.pending_controls.keys().copied().collect();
        for oid in oids {
            if self.workers.contains_key(&oid) {
                self.flush_pending_controls(oid);
            }
        }
    }

    /// Flush one worker's pending controls into its mailbox, in order. Stops
    /// (leaving the rest queued) when the mailbox budget is exhausted, so no
    /// control is ever dropped.
    fn flush_pending_controls(&mut self, db_oid: u32) {
        let Some(mut queue) = self.pending_controls.remove(&db_oid) else {
            return;
        };

        while let Some((payload, kind)) = queue.queue.pop_front() {
            let payload_len = payload.len();

            // Worker gone or mailbox full: keep the entry (in order) and stop.
            if self.mailbox_over_budget(db_oid, payload_len) {
                queue.queue.push_front((payload, kind));
                break;
            }

            let seq = self.seq;
            self.seq = self.seq.saturating_add(1);
            let Some(entry) = self.workers.get_mut(&db_oid) else {
                queue.queue.push_front((payload, kind));
                break;
            };
            entry.mailbox.push(payload, kind, seq);
            queue.bytes = queue.bytes.saturating_sub(payload_len);
        }

        if !queue.queue.is_empty() {
            self.pending_controls.insert(db_oid, queue);
        }
    }
}
