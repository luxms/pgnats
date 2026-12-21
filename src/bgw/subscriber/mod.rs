mod channel;
mod context;
mod nats;

pub mod message;
pub mod pg_api;

use std::{cell::Cell, sync::Arc, time::Instant};

use pgrx::{
    bgworkers::{BackgroundWorker, SignalWakeFlags},
    pg_sys as sys, FromDatum, PgLwLock,
};

use crate::{
    bgw::{
        launcher::{
            message::{ExtensionStatus, LauncherMessage},
            send_message_to_launcher,
        },
        pgrx_wrappers::{
            dsm::{DsmHandle, DynamicSharedMemory},
            shm_mq::ShmMqReceiver,
        },
        ring_queue::RingQueue,
        subscriber::{
            channel::{
                WorkerChannels, CALLBACK_BATCH_SIZE, CALLBACK_BATCH_TIME_SLICE_MS,
                OUTER_SERVICE_BUDGET_MS,
            },
            context::SubscriberContext,
            message::{InternalWorkerMessage, SubscriberMessage},
            nats::NatsConnectionState,
            pg_api::{
                call_function, delete_subject_callback, insert_subject_callback, run_in_transaction,
            },
        },
        LAUNCHER_MESSAGE_BUS, SUBSCRIPTIONS_TABLE_NAME,
    },
    config::{fetch_config, fetch_fdw_server_name},
    constants::{EXTENSION_NAME, FDW_EXTENSION_NAME},
    debug, error, log,
    utils::{extension_oid, get_database_name, unpack_i64_to_oid_dsmh},
    warn,
};

thread_local! {
    /// Marks the subscriber worker's main thread — the OS thread that runs SPI,
    /// drains the launcher `shm_mq`, and dispatches callbacks. Set for the whole
    /// of `background_worker_subscriber_main_internal` so a reentrant
    /// `nats_subscribe`/`nats_unsubscribe` invoked from inside a callback can be
    /// detected and routed to the nonblocking submission path.
    static WORKER_MAIN_THREAD: Cell<bool> = const { Cell::new(false) };
}

/// Whether the current thread is the subscriber worker's main thread.
pub(crate) fn on_worker_main_thread() -> bool {
    WORKER_MAIN_THREAD.with(|flag| flag.get())
}

/// RAII guard that marks the current thread as the worker main thread.
struct WorkerMainGuard;

impl WorkerMainGuard {
    fn enter() -> Self {
        WORKER_MAIN_THREAD.with(|flag| flag.set(true));
        WorkerMainGuard
    }
}

impl Drop for WorkerMainGuard {
    fn drop(&mut self) {
        WORKER_MAIN_THREAD.with(|flag| flag.set(false));
    }
}

#[pgrx::pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn background_worker_subscriber_entry_point(arg: sys::Datum) {
    // SAFETY:
    // Postgres guarantees that `arg` is passed exactly as registered
    // when the background worker was started, and here it is always
    // an INT8 datum.
    let arg = unsafe { i64::from_polymorphic_datum(arg, false, sys::INT8OID) };
    let Some(arg) = arg else {
        error!("Subscriber: failed to extract i64 argument from Datum");
        return;
    };

    let (db_oid, dsmh) = unpack_i64_to_oid_dsmh(arg);

    if let Err(err) = background_worker_subscriber_main(
        &LAUNCHER_MESSAGE_BUS,
        SUBSCRIPTIONS_TABLE_NAME,
        FDW_EXTENSION_NAME,
        db_oid,
        dsmh,
    ) {
        warn!(
            context = format!("Database OID {db_oid}"),
            "Subscriber worker exited with error: {}", err
        );
    }
}

pub fn background_worker_subscriber_main<const N: usize>(
    launcher_bus: &PgLwLock<RingQueue<N>>,
    sub_table_name: &str,
    fdw_extension_name: &str,
    db_oid: sys::Oid,
    dsmh: DsmHandle,
) -> anyhow::Result<()> {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP | SignalWakeFlags::SIGTERM);

    // SAFETY:
    // Must be called from a background worker process before any SPI usage.
    // `db_oid` refers to an existing database.
    unsafe {
        sys::BackgroundWorkerInitializeConnectionByOid(db_oid, sys::InvalidOid, 0);
    }

    let db_name = BackgroundWorker::transaction(|| get_database_name(db_oid)).ok_or_else(|| {
        anyhow::anyhow!("Subscriber: failed to resolve database name for OID {db_oid}",)
    })?;

    let result = background_worker_subscriber_main_internal(
        launcher_bus,
        sub_table_name,
        fdw_extension_name,
        db_oid.to_u32(),
        &db_name,
        dsmh,
    );

    send_message_to_launcher(
        launcher_bus,
        LauncherMessage::SubscriberExit {
            db_oid: db_oid.to_u32(),
            reason: result.as_ref().map(|v| *v).map_err(|err| err.to_string()),
        },
    )?;

    log!(context = db_name, "Subscriber worker stopped gracefully");
    result
}

fn background_worker_subscriber_main_internal<const N: usize>(
    launcher_bus: &PgLwLock<RingQueue<N>>,
    sub_table_name: &str,
    fdw_extension_name: &str,
    db_oid: u32,
    db_name: &str,
    dsmh: DsmHandle,
) -> anyhow::Result<()> {
    let (status, mut extension_oid) = check_extension_status(fdw_extension_name);

    send_message_to_launcher(
        launcher_bus,
        LauncherMessage::DbExtensionStatus { db_oid, status },
    )?;

    if status != ExtensionStatus::Exist {
        log!(
            context = db_name,
            "Extension is not fully installed (status: {:?}). Subscriber background worker is exiting.",
            status
        );
        return Ok(());
    }

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|err| {
            anyhow::anyhow!("Failed to initialize Tokio runtime in subscriber: {err}")
        })?;

    let (channels, receivers) = WorkerChannels::new();

    let config = BackgroundWorker::transaction(|| fetch_config(fdw_extension_name));

    let nats = rt.block_on(NatsConnectionState::new(&config.nats_opt))?;

    let mut ctx = SubscriberContext::new(rt, channels.clone(), nats, config);
    if let Err(err) = ctx.send_notification() {
        warn!(
            context = db_name,
            "Failed to send initial Postgres instance notification: {}", err
        );
    }

    let dsm = DynamicSharedMemory::attach(dsmh)?;
    let mut recv = ShmMqReceiver::attach(&dsm)?;

    if ctx.is_master() {
        log!(context = db_name, "Restoring previous subscription state");

        if let Err(error) = ctx.restore_state(sub_table_name) {
            warn!(
                context = db_name,
                "Failed to restore subscription state: {}", error
            );
        }
    }

    // Mark this OS thread as the worker main thread for the remainder of the
    // function, so reentrant subscribe/unsubscribe calls made from inside a
    // callback take the nonblocking submission path.
    let _worker_main_guard = WorkerMainGuard::enter();

    let mut last_dropped = 0u64;
    // A future extension OID may belong to uncommitted CREATE EXTENSION.
    // Hold at most one command and stop reading shm_mq until it resolves;
    // the existing mailbox limits still provide producer backpressure.
    let mut pending_control = None;

    'bg_loop: while BackgroundWorker::wait_latch(Some(std::time::Duration::from_secs(1))) {
        let (status, current_oid) = check_extension_status(fdw_extension_name);

        match status {
            ExtensionStatus::NoExtension => {
                return Err(anyhow::anyhow!("Extension '{EXTENSION_NAME}' was dropped"));
            }
            ExtensionStatus::NoForeignServer => {
                return Err(anyhow::anyhow!(
                    "Foreign server for '{FDW_EXTENSION_NAME}' was dropped"
                ));
            }
            _ => {}
        }

        // DROP EXTENSION and CREATE EXTENSION (and CREATE SERVER) between two
        // checks: the worker never sees the extension missing, but the
        // subscriptions table it restored from was dropped and created empty.
        // The new extension has a new OID: drop the subscriptions held in
        // memory and load them again from the new table, so callbacks
        // subscribed to the old extension stop being called.
        if current_oid != extension_oid {
            if extension_oid.is_some() {
                log!(
                    context = db_name,
                    "Extension '{}' was dropped and created again; reloading subscriptions",
                    EXTENSION_NAME
                );
                if let Err(error) = ctx.reload_subscriptions(sub_table_name, fdw_extension_name) {
                    warn!(
                        context = db_name,
                        "Failed to reload subscriptions: {}", error
                    );
                    // The old tasks have been invalidated. Retry the new
                    // catalog before dispatching any further work.
                    continue;
                }
            }
            extension_oid = current_oid;
        }

        if let Err(err) = ctx.check_migration(sub_table_name) {
            warn!(context = db_name, "Migration check failed: {}", err);
        }

        if let Some(message) = pending_control.take() {
            match control_readiness(&message, extension_oid) {
                ControlReadiness::Ready => {
                    handle_message_from_shared_queue(message, &channels, &mut ctx, db_name);
                }
                ControlReadiness::Discard => {}
                ControlReadiness::Pending => pending_control = Some(message),
                ControlReadiness::Refresh => {
                    pending_control = Some(message);
                    continue;
                }
            }
        }

        // Service control and callbacks until quiescent, bounded per outer
        // iteration so extension-status / migration checks still run during a
        // continuous callback flood. Control is always served before a bounded
        // callback batch, and re-checked after each batch.
        let outer_start = Instant::now();

        loop {
            let mut control_progress = false;

            // 1a. Drain the launcher shm_mq (forwards control to the control
            //     lane and applies config changes in place).
            while pending_control.is_none() {
                match recv.try_recv() {
                    Ok(Some(buf)) => {
                        control_progress = true;
                        let message = match postcard::from_bytes::<SubscriberMessage>(&buf) {
                            Ok(message) => message,
                            Err(error) => {
                                warn!(
                                    context = db_name,
                                    "Failed to decode message from launcher: {}", error
                                );
                                continue;
                            }
                        };
                        match control_readiness(&message, extension_oid) {
                            ControlReadiness::Ready => {
                                handle_message_from_shared_queue(
                                    message, &channels, &mut ctx, db_name,
                                );
                            }
                            ControlReadiness::Discard => {}
                            ControlReadiness::Pending => pending_control = Some(message),
                            ControlReadiness::Refresh => {
                                pending_control = Some(message);
                                continue 'bg_loop;
                            }
                        }
                    }
                    Ok(None) => break,
                    Err(err) => {
                        warn!(
                            context = db_name,
                            "Error reading message from shared memory queue: {}", err
                        );

                        break 'bg_loop;
                    }
                }
            }

            // 1b. Drain the reliable control lane.
            while let Ok(message) = receivers.control.try_recv() {
                control_progress = true;

                if ctx.is_replica() {
                    debug!("Received internal message on replica. Ignoring.");
                    continue;
                }

                handle_internal_message(&mut ctx, message, sub_table_name, db_name);
            }

            // 2. A bounded batch of callbacks (or a time slice), then re-check
            //    control.
            let batch_start = Instant::now();
            let mut processed = 0usize;
            while processed < CALLBACK_BATCH_SIZE
                && batch_start.elapsed().as_millis() < CALLBACK_BATCH_TIME_SLICE_MS as u128
            {
                match receivers.callback.try_recv() {
                    Ok(message) => {
                        processed += 1;

                        if ctx.is_replica() {
                            continue;
                        }

                        handle_internal_message(&mut ctx, message, sub_table_name, db_name);
                    }
                    Err(_) => break,
                }
            }

            // 3. Quiescent (nothing processed) or the outer budget is spent:
            //    yield to the outer loop so periodic checks still run.
            if processed == 0 && !control_progress {
                break;
            }
            if outer_start.elapsed().as_millis() >= OUTER_SERVICE_BUDGET_MS as u128 {
                break;
            }
        }

        // Observability: report dropped callbacks and callback-lane depth.
        let dropped = channels.metrics().dropped_callbacks();
        if dropped != last_dropped {
            warn!(
                context = db_name,
                "Dropped {} callback(s): bounded callback lane full (Core NATS is at-most-once)",
                dropped
            );
            last_dropped = dropped;
        }
        if receivers.callback_depth() > 0 {
            debug!(
                context = db_name,
                "Callback lane depth: {}, cumulative drops: {}",
                receivers.callback_depth(),
                dropped
            );
        }
    }

    log!(context = db_name, "END");

    Ok(())
}

fn handle_message_from_shared_queue(
    msg: SubscriberMessage,
    channels: &WorkerChannels,
    ctx: &mut SubscriberContext,
    db_name: &str,
) {
    match msg {
        SubscriberMessage::NewConfig {
            extension_oid: oid,
            config,
            ..
        } => {
            if !control_matches_extension(oid) {
                return;
            }
            debug!(
                context = db_name,
                "Received NewConfig message. Config: {:?}. Applying updated NATS configuration...",
                config
            );

            if let Err(err) = ctx.apply_config(config) {
                warn!(
                    context = db_name,
                    "Failed to apply new NATS configuration: {}", err
                );
            } else {
                debug!(
                    context = db_name,
                    "Successfully applied new NATS configuration"
                );
            }
        }
        SubscriberMessage::Subscribe {
            extension_oid,
            subject,
            fn_name,
            ..
        } => {
            debug!(
                context = db_name,
                "Handling Subscribe for subject '{}', fn '{}'", subject, fn_name
            );

            channels.send_control(InternalWorkerMessage::Subscribe {
                extension_oid,
                register: true,
                subject: subject.to_string(),
                fn_name: fn_name.to_string(),
            });
        }
        SubscriberMessage::Unsubscribe {
            extension_oid,
            subject,
            fn_name,
            ..
        } => {
            debug!(
                context = db_name,
                "Handling Unsubscribe for subject '{}', fn '{}'", subject, fn_name
            );

            channels.send_control(InternalWorkerMessage::Unsubscribe {
                extension_oid,
                subject: Arc::from(subject.as_str()),
                fn_name: Arc::from(fn_name.as_str()),
            });
        }
        #[cfg(any(test, feature = "pg_test"))]
        SubscriberMessage::ChangeStatus { is_master } => {
            if is_master {
                ctx.fetch_status = crate::bgw::subscriber::pg_api::PgInstanceStatus::Master;
            } else {
                ctx.fetch_status = crate::bgw::subscriber::pg_api::PgInstanceStatus::Replica;
            }
        }
    }
}

fn handle_internal_message(
    ctx: &mut SubscriberContext,
    msg: InternalWorkerMessage,
    subscriptions_table_name: &str,
    db_name: &str,
) {
    match msg {
        InternalWorkerMessage::Subscribe {
            extension_oid,
            register,
            subject,
            fn_name,
        } => {
            if !control_matches_extension(extension_oid) {
                return;
            }
            debug!(
                context = db_name,
                "Received subscription request: subject='{}', fn='{}'", subject, fn_name
            );

            if register {
                if let Err(error) = BackgroundWorker::transaction(|| {
                    insert_subject_callback(subscriptions_table_name, &subject, &fn_name)
                }) {
                    warn!(
                        context = db_name,
                        "Failed to register subscription in catalog: subject='{}', callback='{}': {}",
                        subject,
                        fn_name,
                        error
                    );
                } else {
                    debug!(
                        context = db_name,
                        "Inserted subject callback: subject='{}', callback='{}'", subject, fn_name
                    );
                }
            }

            ctx.handle_subscribe(Arc::from(subject), Arc::from(fn_name));
        }
        InternalWorkerMessage::Unsubscribe {
            extension_oid,
            subject,
            fn_name,
        } => {
            if !control_matches_extension(extension_oid) {
                return;
            }
            debug!(
                context = db_name,
                "Received unsubscription request: subject='{}', fn='{}'", subject, fn_name,
            );

            if let Err(error) = BackgroundWorker::transaction(|| {
                delete_subject_callback(subscriptions_table_name, &subject, &fn_name)
            }) {
                warn!(
                    context = db_name,
                    "Failed to remove subscription from catalog: subject='{}', callback='{}': {}",
                    subject,
                    fn_name,
                    error
                );
            } else {
                debug!(
                    context = db_name,
                    "Deleted subject callback: subject='{}', callback='{}'", subject, fn_name
                );
            }

            ctx.handle_unsubscribe(subject, fn_name);
        }
        InternalWorkerMessage::CallbackCall {
            generation,
            subject,
            data,
        } => {
            debug!(
                context = db_name,
                "Dispatching callbacks for subject '{}'", subject
            );

            ctx.handle_callback(generation, &subject, data, db_name, |callback, data| {
                run_in_transaction(|| call_function(callback, data))
            });
        }
        InternalWorkerMessage::UnsubscribeSubject {
            generation,
            subject,
            reason,
        } => {
            if !ctx.is_current_generation(generation) {
                return;
            }
            warn!(
                context = db_name,
                "Unsubscribing subject due to: {}", reason
            );
            ctx.handle_unsubscribe_subject(&subject)
        }
    }
}

/// Admitted commands belong to the extension that accepted them, not a later
/// extension installed in the same database. Check on the backend thread;
/// launcher and NATS threads cannot inspect this database's catalogs.
fn control_matches_extension(oid: u32) -> bool {
    BackgroundWorker::transaction(|| extension_oid(EXTENSION_NAME))
        .is_some_and(|current| current.to_u32() == oid)
}

enum ControlReadiness {
    Ready,
    Discard,
    Pending,
    Refresh,
}

fn control_readiness(
    message: &SubscriberMessage,
    observed_oid: Option<sys::Oid>,
) -> ControlReadiness {
    let (oid, origin_xid) = match message {
        SubscriberMessage::NewConfig {
            extension_oid,
            origin_xid,
            ..
        }
        | SubscriberMessage::Subscribe {
            extension_oid,
            origin_xid,
            ..
        }
        | SubscriberMessage::Unsubscribe {
            extension_oid,
            origin_xid,
            ..
        } => (*extension_oid, *origin_xid),
        #[cfg(any(test, feature = "pg_test"))]
        SubscriberMessage::ChangeStatus { .. } => return ControlReadiness::Ready,
    };
    let current_oid = BackgroundWorker::transaction(|| extension_oid(EXTENSION_NAME));
    if current_oid != observed_oid {
        return ControlReadiness::Refresh;
    }
    if current_oid.is_some_and(|current| current.to_u32() == oid) {
        return ControlReadiness::Ready;
    }

    // CREATE EXTENSION and its validator can send commands before commit.
    // A full XID distinguishes those commands from obsolete requests without
    // guessing OID order or retaining an unbounded history of retired OIDs.
    let status = run_in_transaction(|| {
        pgrx::PgTryBuilder::new(|| {
            pgrx::Spi::get_one_with_args::<String>(
                "SELECT pg_catalog.pg_xact_status($1::pg_catalog.xid8)",
                &[origin_xid.to_string().into()],
            )
            .map_err(|error| pg_api::CallError::Other(error.into()))
        })
        .catch_others(|error| Err(pg_api::CallError::Other(anyhow::anyhow!("{error:?}"))))
        .execute()
    });
    match status {
        Ok(Some(status)) if status == "in progress" => ControlReadiness::Pending,
        Err(error) => {
            warn!("Failed to check pending control transaction: {error:?}");
            ControlReadiness::Pending
        }
        _ => {
            // The origin may have committed after the first catalog read.
            // Use a new transaction/snapshot before declaring its OID obsolete.
            let current_oid = BackgroundWorker::transaction(|| extension_oid(EXTENSION_NAME));
            if current_oid != observed_oid {
                ControlReadiness::Refresh
            } else if current_oid.is_some_and(|current| current.to_u32() == oid) {
                ControlReadiness::Ready
            } else {
                ControlReadiness::Discard
            }
        }
    }
}

/// The extension's status, and its OID when it is installed: a new OID means
/// it was dropped and created again.
fn check_extension_status(fdw_extension_name: &str) -> (ExtensionStatus, Option<sys::Oid>) {
    let oid = BackgroundWorker::transaction(|| extension_oid(EXTENSION_NAME));

    let status = if oid.is_none() {
        ExtensionStatus::NoExtension
    } else if BackgroundWorker::transaction(|| fetch_fdw_server_name(fdw_extension_name)).is_some()
    {
        ExtensionStatus::Exist
    } else {
        ExtensionStatus::NoForeignServer
    };
    (status, oid)
}
