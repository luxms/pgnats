use std::{collections::HashMap, io::Cursor, time::Duration};

use async_nats::{
    jetstream::{
        kv::Store,
        object_store::{ObjectInfo, ObjectStore},
        Context,
    },
    Client, Request,
};

use futures::StreamExt;
use tokio::io::{AsyncReadExt, BufReader};

use crate::{
    config::{Config, NatsTlsOptions},
    utils::{extract_headers, FromBytes, ToBytes},
};

pub struct NatsClient {
    connection: Option<Client>,
    jetstream: Option<Context>,
    cached_buckets: HashMap<String, Store>,
    cached_object_stores: HashMap<String, ObjectStore>,
    current_config: Option<Config>,
    config_fetcher: fn() -> Config,
}

impl NatsClient {
    pub fn new(config: Option<Config>, config_fetcher: fn() -> Config) -> Self {
        Self {
            current_config: config,
            config_fetcher,
            connection: None,
            jetstream: None,
            cached_buckets: HashMap::new(),
            cached_object_stores: HashMap::new(),
        }
    }

    pub async fn publish(
        &mut self,
        subject: impl ToString,
        message: impl ToBytes,
        reply: Option<impl ToString>,
        headers: Option<serde_json::Value>,
    ) -> anyhow::Result<()> {
        let subject = subject.to_string();
        let message: Vec<u8> = message.to_bytes()?;
        let conn = self.get_connection().await?;
        let headers = headers.map(extract_headers);

        if let Some(reply) = reply {
            let reply = reply.to_string();

            if let Some(headers) = headers {
                conn.publish_with_reply_and_headers(subject, reply, headers, message.into())
                    .await?;
            } else {
                conn.publish_with_reply(subject, reply, message.into())
                    .await?;
            }
        } else if let Some(headers) = headers {
            conn.publish_with_headers(subject, headers, message.into())
                .await?;
        } else {
            conn.publish(subject, message.into()).await?;
        }

        Ok(())
    }

    /// Send a request to `subject` and await a single reply, bounded by `timeout`.
    ///
    /// The deadline is authoritative: `send_request` is wrapped in
    /// [`tokio::time::timeout`], so a responder that never replies cannot block
    /// the backend beyond `timeout` (which the caller derives from
    /// `pgnats.request_timeout_max_ms`). On expiry a clear error is returned.
    pub async fn request(
        &mut self,
        subject: impl ToString,
        message: impl ToBytes,
        timeout: Duration,
    ) -> anyhow::Result<Vec<u8>> {
        let subject = subject.to_string();
        let message: Vec<u8> = message.to_bytes()?;

        let request = Request::new().payload(message.into());

        let result = tokio::time::timeout(
            timeout,
            self.get_connection()
                .await?
                .send_request(subject.clone(), request),
        )
        .await
        .map_err(|_| {
            anyhow::anyhow!("nats_request timed out for subject '{subject}' after {timeout:?} without a reply")
        })??;

        Ok(result.payload.to_vec())
    }

    pub async fn publish_stream(
        &mut self,
        subject: impl ToString,
        message: impl ToBytes,
        headers: Option<serde_json::Value>,
    ) -> anyhow::Result<()> {
        let subject = subject.to_string();
        let message: Vec<u8> = message.to_bytes()?;
        let headers = headers.map(extract_headers);
        let js = self.get_jetstream().await?;

        if let Some(headers) = headers {
            let _ = js
                .publish_with_headers(subject, headers, message.into())
                .await?;
        } else {
            let _ = js.publish(subject, message.into()).await?;
        }

        Ok(())
    }

    pub async fn invalidate_connection(&mut self) {
        let connection = { self.connection.take() };

        {
            self.cached_buckets.clear();
            self.cached_object_stores.clear();
            let _ = self.jetstream.take();
            let _ = self.current_config.take();
        }

        if let Some(conn) = connection {
            let _ = conn.drain().await;
        }
    }

    pub async fn check_and_invalidate_connection(&mut self, new_config: Config) {
        let (changed, new_config) = {
            let config = &self.current_config;

            let changed = config.as_ref().map(|c| &c.nats_opt) != Some(&new_config.nats_opt);

            (changed, new_config)
        };

        if changed {
            self.invalidate_connection().await;

            self.current_config = Some(new_config);
        }
    }

    pub async fn put_value(
        &mut self,
        bucket: impl ToString,
        key: impl AsRef<str>,
        data: impl ToBytes,
    ) -> anyhow::Result<u64> {
        let bucket = self.get_or_create_bucket(bucket).await?;
        let data: Vec<u8> = data.to_bytes()?;
        let version = bucket.put(key, data.into()).await?;

        Ok(version)
    }

    pub async fn get_value<T: FromBytes>(
        &mut self,
        bucket: impl ToString,
        key: impl Into<String>,
    ) -> anyhow::Result<Option<T>> {
        let bucket = self.get_or_create_bucket(bucket).await?;

        bucket
            .get(key)
            .await?
            .map(|d| d.to_vec())
            .map(T::from_bytes)
            .transpose()
    }

    pub async fn delete_value(
        &mut self,
        bucket: impl ToString,
        key: impl AsRef<str>,
    ) -> anyhow::Result<()> {
        let bucket = self.get_or_create_bucket(bucket).await?;
        bucket.delete(key).await?;

        Ok(())
    }

    pub async fn get_server_info(&mut self) -> anyhow::Result<async_nats::ServerInfo> {
        let connection = self.get_connection().await?;
        Ok(connection.server_info())
    }

    pub async fn get_file(
        &mut self,
        store: impl ToString,
        name: impl AsRef<str> + Send,
    ) -> anyhow::Result<Vec<u8>> {
        let store = self.get_or_create_object_store(store).await?;
        let mut file = store.get(name).await?;

        // Object metadata is supplied by the broker. Do not allocate based on
        // its claimed size before any object bytes have arrived.
        let mut content = Vec::new();
        let _ = file.read_to_end(&mut content).await?;

        Ok(content)
    }

    pub async fn put_file(
        &mut self,
        store: impl ToString,
        name: impl AsRef<str>,
        content: Vec<u8>,
    ) -> anyhow::Result<()> {
        let store = self.get_or_create_object_store(store).await?;
        let mut reader = BufReader::new(Cursor::new(content));
        let _ = store.put(name.as_ref(), &mut reader).await?;

        Ok(())
    }

    pub async fn delete_file(
        &mut self,
        store: impl ToString,
        name: impl AsRef<str>,
    ) -> anyhow::Result<()> {
        let store = self.get_or_create_object_store(store).await?;
        store.delete(name).await.map_err(|e| e.into())
    }

    pub async fn get_file_info(
        &mut self,
        store: impl ToString,
        name: impl AsRef<str>,
    ) -> anyhow::Result<ObjectInfo> {
        let store = self.get_or_create_object_store(store).await?;
        store.info(name).await.map_err(|e| e.into())
    }

    pub async fn get_file_list(&mut self, store: impl ToString) -> anyhow::Result<Vec<ObjectInfo>> {
        let store = self.get_or_create_object_store(store).await?;
        let mut vec = vec![];
        let mut list = store.list().await?;

        while let Some(object) = list.next().await {
            vec.push(object?);
        }

        Ok(vec)
    }
}

impl NatsClient {
    #[allow(clippy::expect_used)]
    async fn get_connection(&mut self) -> anyhow::Result<&Client> {
        if self.connection.is_none() {
            self.initialize_connection().await?;
        }

        Ok(self
            .connection
            .as_ref()
            .expect("unreachable, must be initialized"))
    }

    #[allow(clippy::expect_used)]
    async fn get_jetstream(&mut self) -> anyhow::Result<&Context> {
        if self.connection.is_none() {
            self.initialize_connection().await?;
        }

        Ok(self
            .jetstream
            .as_ref()
            .expect("unreachable, must be initialized"))
    }

    #[allow(clippy::expect_used)]
    async fn get_or_create_bucket(&mut self, bucket: impl ToString) -> anyhow::Result<&Store> {
        let bucket = bucket.to_string();

        if !self.cached_buckets.contains_key(&bucket) {
            let new_store = {
                let jetstream = self.get_jetstream().await?;

                if let Ok(store) = jetstream.get_key_value(&bucket).await {
                    store
                } else {
                    jetstream
                        .create_key_value(async_nats::jetstream::kv::Config {
                            bucket: bucket.clone(),
                            ..Default::default()
                        })
                        .await?
                }
            };

            let _ = self.cached_buckets.insert(bucket.clone(), new_store);
        }

        Ok(self
            .cached_buckets
            .get(&bucket)
            .expect("unreachable, must be initialized"))
    }

    #[allow(clippy::expect_used)]
    async fn get_or_create_object_store(
        &mut self,
        store: impl ToString,
    ) -> anyhow::Result<&ObjectStore> {
        let bucket = store.to_string();

        if !self.cached_object_stores.contains_key(&bucket) {
            let new_store = {
                let jetstream = self.get_jetstream().await?;

                if let Ok(store) = jetstream.get_object_store(&bucket).await {
                    store
                } else {
                    jetstream
                        .create_object_store(async_nats::jetstream::object_store::Config {
                            bucket: bucket.clone(),
                            ..Default::default()
                        })
                        .await?
                }
            };

            let _ = self.cached_object_stores.insert(bucket.clone(), new_store);
        }

        Ok(self
            .cached_object_stores
            .get(&bucket)
            .expect("unreachable, must be initialized"))
    }

    async fn initialize_connection(&mut self) -> anyhow::Result<()> {
        let config = self.current_config.get_or_insert_with(self.config_fetcher);

        let mut opts = async_nats::ConnectOptions::new().client_capacity(config.nats_opt.capacity);

        if let Some(tls) = &config.nats_opt.tls {
            if let Ok(root) = std::env::current_dir() {
                match tls {
                    NatsTlsOptions::Tls { ca } => {
                        opts = opts.require_tls(true).add_root_certificates(root.join(ca))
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

        let connection = opts
            .connect(format!(
                "{0}:{1}",
                config.nats_opt.host, config.nats_opt.port
            ))
            .await
            .inspect_err(|_| {
                self.current_config = None;
            })?;

        let mut jetstream = async_nats::jetstream::new(connection.clone());
        jetstream.set_timeout(std::time::Duration::from_secs(5));

        self.connection = Some(connection);
        self.jetstream = Some(jetstream);

        Ok(())
    }
}
