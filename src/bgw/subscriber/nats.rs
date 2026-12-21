use std::{
    collections::{hash_map::Entry, HashMap, HashSet},
    sync::Arc,
};

use tokio::task::JoinHandle;
use tokio_stream::StreamExt;

use crate::{
    bgw::subscriber::{channel::WorkerChannels, pg_api::CallError, InternalWorkerMessage},
    config::{NatsConnectionOptions, NatsTlsOptions},
    warn,
};

pub(super) struct NatsSubscription {
    handler: JoinHandle<()>,
    funcs: HashSet<Arc<str>>,
}

pub(super) struct NatsConnectionState {
    client: async_nats::Client,
    subscriptions: HashMap<Arc<str>, NatsSubscription>,
    // Captured by each task, so queued messages cannot cross a full reset.
    generation: u64,
}

impl NatsConnectionState {
    pub(super) async fn new(config: &NatsConnectionOptions) -> anyhow::Result<Self> {
        let client = Self::connect_nats(config).await?;
        Ok(Self {
            client,
            subscriptions: HashMap::new(),
            generation: 0,
        })
    }

    pub(super) fn subscribe(
        &mut self,
        subject: Arc<str>,
        fn_name: Arc<str>,
        rt: &tokio::runtime::Runtime,
        channels: WorkerChannels,
    ) {
        match self.subscriptions.entry(subject.clone()) {
            // Subject already exists; update or add the function handler
            Entry::Occupied(mut s) => {
                let _ = s.get_mut().funcs.insert(fn_name);
            }
            // First time subscribing to this subject
            Entry::Vacant(se) => {
                // Spawn a new handler task for the function
                let handler = Self::spawn_subscription_task(
                    self.client.clone(),
                    rt,
                    channels,
                    subject.clone(),
                    self.generation,
                );

                let _ = se.insert(NatsSubscription {
                    handler,
                    funcs: HashSet::from([fn_name]),
                });
            }
        }
    }

    pub(super) fn unsubscribe(&mut self, subject: Arc<str>, fn_name: Arc<str>) {
        if let Entry::Occupied(mut e) = self.subscriptions.entry(subject.clone()) {
            let _ = e.get_mut().funcs.remove(&fn_name);

            if e.get().funcs.is_empty() {
                let sub = e.remove();
                sub.handler.abort();
            }
        }
    }

    pub(super) fn unsubscribe_subject(&mut self, subject: &str) {
        if let Some(sub) = self.subscriptions.remove(subject) {
            sub.handler.abort();
        }
    }

    pub(super) fn unsubscribe_all(&mut self) -> HashMap<Arc<str>, NatsSubscription> {
        // Invalidate queued messages before cancellation, which is asynchronous.
        // Never wrap and reuse an identity: MAX is reserved as invalid, so an
        // exhausted worker rejects task messages until it is restarted.
        self.generation = self.generation.saturating_add(1);
        let subs = std::mem::take(&mut self.subscriptions);
        for sub in subs.values() {
            sub.handler.abort();
        }

        subs
    }

    pub(super) fn is_current_generation(&self, generation: u64) -> bool {
        self.generation != u64::MAX && self.generation == generation
    }

    pub(super) fn run_callbacks(
        &mut self,
        generation: u64,
        subject: &str,
        db_name: &str,
        data: Arc<[u8]>,
        callback: impl Fn(&str, &[u8]) -> Result<(), CallError>,
    ) {
        if !self.is_current_generation(generation) {
            return;
        }
        if let Some(subject) = self.subscriptions.get_mut(subject) {
            subject.funcs.retain(|fnname| {
                if let Err(err) = callback(fnname, &data) {
                    match err {
                        CallError::NotFound => {
                            warn!(
                                context = db_name,
                                "Function '{fnname}' was dropped, unregistering...",
                            );
                            false
                        }
                        CallError::Other(err) => {
                            warn!(
                                context = db_name,
                                "Error while calling subscriber function '{fnname}': {err:?}",
                            );
                            true
                        }
                    }
                } else {
                    true
                }
            });
        }
    }

    pub(super) fn reconnect_nats(
        &mut self,
        config: &NatsConnectionOptions,
        rt: &tokio::runtime::Runtime,
        channels: WorkerChannels,
    ) -> anyhow::Result<()> {
        let client = rt.block_on(Self::connect_nats(config))?;

        let mut subs = self.unsubscribe_all();

        for (subject, sub) in &mut subs {
            sub.handler = Self::spawn_subscription_task(
                client.clone(),
                rt,
                channels.clone(),
                subject.clone(),
                self.generation,
            );
        }

        self.client = client;
        self.subscriptions = subs;

        Ok(())
    }

    pub(super) async fn publish(&self, subject: String, body: Vec<u8>) -> anyhow::Result<()> {
        self.client.publish(subject, body.into()).await?;
        self.client.flush().await?;

        Ok(())
    }
    pub(super) async fn drain(&self) -> anyhow::Result<()> {
        self.client.drain().await?;

        Ok(())
    }

    async fn connect_nats(config: &NatsConnectionOptions) -> anyhow::Result<async_nats::Client> {
        let mut opts = async_nats::ConnectOptions::new().client_capacity(config.capacity);

        if let Some(tls) = &config.tls {
            if let Ok(root) = std::env::current_dir() {
                match tls {
                    NatsTlsOptions::Tls { ca } => {
                        opts = opts.require_tls(true).add_root_certificates(root.join(ca));
                    }
                    NatsTlsOptions::MutualTls { ca, cert, key } => {
                        opts = opts
                            .require_tls(true)
                            .add_root_certificates(root.join(ca))
                            .add_client_certificate(root.join(cert), root.join(key));
                    }
                }
            }
        }

        Ok(opts
            .connect(format!("{}:{}", config.host, config.port))
            .await?)
    }

    fn spawn_subscription_task(
        client: async_nats::Client,
        rt: &tokio::runtime::Runtime,
        channels: WorkerChannels,
        subject: Arc<str>,
        generation: u64,
    ) -> JoinHandle<()> {
        rt.spawn(async move {
            match client.subscribe(subject.to_string()).await {
                Ok(mut sub) => {
                    while let Some(msg) = sub.next().await {
                        // At-most-once: drop (and count) when the bounded
                        // callback lane is full; never block the task.
                        let _ = channels.try_send_callback(InternalWorkerMessage::CallbackCall {
                            generation,
                            subject: subject.clone(),
                            data: Arc::from(msg.payload.to_vec()),
                        });
                    }
                }
                Err(err) => {
                    // A subscribe failure is a control message: reliable, not
                    // subject to the bounded callback lane.
                    channels.send_control(InternalWorkerMessage::UnsubscribeSubject {
                        generation,
                        subject: subject.clone(),
                        reason: err.to_string(),
                    });
                }
            }
        })
    }
}

impl Drop for NatsConnectionState {
    fn drop(&mut self) {
        let _ = self.unsubscribe_all();
    }
}
