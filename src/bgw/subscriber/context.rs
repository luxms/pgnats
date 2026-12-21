use std::sync::Arc;

use pgrx::{bgworkers::BackgroundWorker, PgTryBuilder};

use crate::{
    bgw::{
        notification::PgInstanceNotification,
        subscriber::{
            channel::WorkerChannels,
            pg_api::{
                fetch_status, fetch_subject_with_callbacks, run_in_transaction, CallError,
                PgInstanceStatus,
            },
            NatsConnectionState,
        },
    },
    config::{fetch_config, Config},
};

pub struct SubscriberContext {
    channels: WorkerChannels,

    rt: tokio::runtime::Runtime,
    config: Config,
    nats: NatsConnectionState,
    status: PgInstanceStatus,

    #[cfg(any(test, feature = "pg_test"))]
    pub(super) fetch_status: PgInstanceStatus,
}

impl SubscriberContext {
    pub(super) fn new(
        rt: tokio::runtime::Runtime,
        channels: WorkerChannels,
        nats: NatsConnectionState,
        config: Config,
    ) -> Self {
        let status = BackgroundWorker::transaction(fetch_status);

        Self {
            rt,
            channels,
            nats,
            config,
            status,
            #[cfg(any(test, feature = "pg_test"))]
            fetch_status: status,
        }
    }

    pub fn check_migration(&mut self, subscriptions_table_name: &str) -> anyhow::Result<()> {
        #[cfg(not(feature = "pg_test"))]
        let state = BackgroundWorker::transaction(fetch_status);

        #[cfg(feature = "pg_test")]
        let state = self.fetch_status;

        match (self.status, state) {
            (PgInstanceStatus::Master, PgInstanceStatus::Replica) => {
                self.status = PgInstanceStatus::Replica;
                let _ = self.nats.unsubscribe_all();

                self.send_notification()?;
            }
            (PgInstanceStatus::Replica, PgInstanceStatus::Master) => {
                self.status = PgInstanceStatus::Master;
                self.restore_state(subscriptions_table_name)?;

                self.send_notification()?;
            }
            _ => {}
        }

        Ok(())
    }

    pub fn apply_config(&mut self, config: Config) -> anyhow::Result<()> {
        if self.config.nats_opt != config.nats_opt {
            self.nats
                .reconnect_nats(&config.nats_opt, &self.rt, self.channels.clone())?;
        }
        self.config = config;
        Ok(())
    }

    pub fn restore_state(&mut self, subscriptions_table_name: &str) -> anyhow::Result<()> {
        let subs = run_in_transaction(|| {
            fetch_subject_with_callbacks(subscriptions_table_name).map_err(CallError::Other)
        })
        .map_err(|err| anyhow::anyhow!("Failed to read subscriptions: {err:?}"))?;

        for (subject, fn_name) in subs {
            // Restore on the main thread rather than queuing controls that
            // could outlive the extension whose table supplied these rows.
            self.handle_subscribe(Arc::from(subject), Arc::from(fn_name));
        }

        Ok(())
    }

    /// Drops the old subscriptions, reloads the committed server configuration,
    /// and, on a primary, subscribes to the current catalog entries.
    pub fn reload_subscriptions(
        &mut self,
        subscriptions_table_name: &str,
        fdw_extension_name: &str,
    ) -> anyhow::Result<()> {
        let _ = self.nats.unsubscribe_all();
        // The validator's NewConfig can arrive before its CREATE SERVER commits.
        // Re-read committed settings so reload never depends on that message.
        let config = run_in_transaction(|| {
            PgTryBuilder::new(|| Ok(fetch_config(fdw_extension_name)))
                .catch_others(|error| {
                    Err(CallError::Other(anyhow::anyhow!(
                        "Failed to read server configuration: {error:?}"
                    )))
                })
                .execute()
        })
        .map_err(|error| anyhow::anyhow!("Failed to reload server configuration: {error:?}"))?;
        self.apply_config(config)?;
        if self.is_master() {
            self.restore_state(subscriptions_table_name)?;
        }
        Ok(())
    }

    pub fn is_master(&self) -> bool {
        self.status == PgInstanceStatus::Master
    }

    pub fn is_replica(&self) -> bool {
        self.status == PgInstanceStatus::Replica
    }

    pub fn handle_subscribe(&mut self, subject: Arc<str>, fn_name: Arc<str>) {
        self.nats
            .subscribe(subject, fn_name, &self.rt, self.channels.clone());
    }

    pub fn handle_unsubscribe(&mut self, subject: Arc<str>, fn_name: Arc<str>) {
        self.nats.unsubscribe(subject, fn_name);
    }

    pub fn handle_unsubscribe_subject(&mut self, subject: &str) {
        self.nats.unsubscribe_subject(subject);
    }

    pub fn is_current_generation(&self, generation: u64) -> bool {
        self.nats.is_current_generation(generation)
    }

    pub fn handle_callback(
        &mut self,
        generation: u64,
        subject: &str,
        data: Arc<[u8]>,
        db_name: &str,
        callback: impl Fn(&str, &[u8]) -> Result<(), CallError>,
    ) {
        self.nats
            .run_callbacks(generation, subject, db_name, data, callback);
    }

    pub fn send_notification(&self) -> anyhow::Result<()> {
        let config = &self.config;
        let status = self.status;

        let notification = BackgroundWorker::transaction(|| {
            PgInstanceNotification::new(status, config.patroni_url.as_deref())
        })
        .ok_or_else(|| anyhow::anyhow!("Failed to construct PgInstanceNotification: missing or invalid listen_addresses or port GUC"))?;

        let notification = serde_json::to_vec(&notification)
            .map_err(|err| anyhow::anyhow!("Failed to serialize PgInstanceNotification: {err}"))?;

        self.rt
            .block_on(
                self.nats
                    .publish(config.notify_subject.clone(), notification),
            )
            .map_err(|err| anyhow::anyhow!("Failed to publish notification to NATS: {err}"))
    }
}

impl Drop for SubscriberContext {
    fn drop(&mut self) {
        let _ = self.rt.block_on(self.nats.drain());
    }
}
