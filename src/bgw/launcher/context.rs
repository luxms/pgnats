use std::collections::HashMap;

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

#[derive(Default)]
pub struct LauncherContext {
    pending_workers: HashMap<u32, WorkerEntry<RunningState>>,
    workers: HashMap<u32, WorkerEntry<RunningState>>,
    terminated_workers: HashMap<u32, WorkerEntry<TerminatedState>>,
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
        }
    }

    /// Deliver queued control messages to workers, nonblocking and fairly.
    ///
    /// Bounded round-robin: every worker gets at most one send per round, for a
    /// fixed number of rounds. A worker whose transport queue is full
    /// (`WouldBlock`) keeps its frame pending and is skipped; others are still
    /// served. A detached worker has its mailbox dropped and is shut down.
    pub fn flush_mailboxes(&mut self) {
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

    /// Route a single decoded launcher message. Returns `Err(Overload)` when a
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
            LauncherMessage::NewConfig { db_oid, config } => {
                match self.handle_new_config_message(db_oid, config, entry_point)? {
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
                subject,
                fn_name,
            } => {
                self.enqueue_control(
                    db_oid,
                    SubscriberMessage::Subscribe { subject, fn_name },
                    ControlKind::Subscribe,
                )?;
                debug!(
                    context = "LAUNCHER",
                    "Registered subscription: db_oid={}", db_oid
                );
            }
            LauncherMessage::Unsubscribe {
                db_oid,
                subject,
                fn_name,
            } => {
                self.enqueue_control(
                    db_oid,
                    SubscriberMessage::Unsubscribe { subject, fn_name },
                    ControlKind::Unsubscribe,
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
        config: Config,
        entry_point: &str,
    ) -> Result<Option<String>, DispatchError> {
        if self.workers.contains_key(&db_oid) {
            self.enqueue_control(
                db_oid,
                SubscriberMessage::NewConfig { config },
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
        subject: String,
        fn_name: String,
    ) -> Result<(), DispatchError> {
        self.enqueue_control(
            db_oid,
            SubscriberMessage::Subscribe { subject, fn_name },
            ControlKind::Subscribe,
        )
    }

    pub fn handle_unsubscribe_message(
        &mut self,
        db_oid: u32,
        subject: String,
        fn_name: String,
    ) -> Result<(), DispatchError> {
        self.enqueue_control(
            db_oid,
            SubscriberMessage::Unsubscribe { subject, fn_name },
            ControlKind::Unsubscribe,
        )
    }

    pub fn handle_subscriber_exit_message(&mut self, db_oid: u32) {
        self.shutdown_worker(db_oid);
    }

    pub fn handle_foreign_server_dropped(&mut self, db_oid: u32) {
        self.shutdown_worker(db_oid);
    }

    #[cfg(any(test, feature = "pg_test"))]
    pub fn handle_change_status(&mut self, db_oid: u32, is_master: bool) -> Result<(), DispatchError> {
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

    /// Enqueue a serialized control message for a running worker, enforcing the
    /// per-worker and global byte budgets.
    ///
    /// - mailbox full → `Defer(db_oid)` (retry next cycle, in order);
    /// - worker still starting → `Defer(db_oid)`;
    /// - no worker at all / oversized payload / serialization failure →
    ///   `Failed` (an explicit, logged failure — never a silent drop).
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

        // Sum the global budget before taking a mutable borrow of the target
        // worker entry.
        let global_bytes: usize = self.workers.values().map(|e| e.mailbox.byte_len()).sum();

        if let Some(entry) = self.workers.get_mut(&db_oid) {
            let over_budget = entry.mailbox.byte_len().saturating_add(payload.len())
                > MAX_MAILBOX_BYTES_PER_WORKER
                || global_bytes.saturating_add(payload.len()) > MAX_MAILBOX_BYTES_GLOBAL
                || entry.mailbox.len() >= MAX_MAILBOX_MESSAGES_PER_WORKER;

            if over_budget {
                return Err(DispatchError::Defer(db_oid));
            }

            let seq = self.seq;
            self.seq = self.seq.saturating_add(1);
            entry.mailbox.push(payload, kind, seq);

            return Ok(());
        }

        // No running worker for this database.
        if self.pending_workers.contains_key(&db_oid) {
            // The worker is still starting; defer until it registers.
            return Err(DispatchError::Defer(db_oid));
        }

        Err(DispatchError::Failed(anyhow::anyhow!(
            "no background worker for database {db_oid}; subscription not installed"
        )))
    }
}
