use std::cell::RefCell;

use crate::{config::fetch_config, constants::FDW_EXTENSION_NAME, nats_client::NatsClient};

thread_local! {
    pub static CTX: RefCell<Context> = RefCell::new(create_context());
}

pub struct Context {
    pub nats_connection: NatsClient,
    pub rt: tokio::runtime::Runtime,
}

pub(crate) fn with_authorized_context<R>(f: impl FnOnce(&mut Context) -> R) -> R {
    let config = crate::config::fetch_authorized_config(FDW_EXTENSION_NAME);
    CTX.with_borrow_mut(|ctx| {
        // Refresh before using any cached handle. A new server/configuration must
        // not authorize use of credentials retained from the previous server.
        ctx.rt
            .block_on(ctx.nats_connection.check_and_invalidate_connection(config));
        f(ctx)
    })
}

// The extension is useless without tokio runtime. It has to panic if the runtime cannot be initialized.
// pgrx will handle the panic properly.
#[allow(clippy::expect_used)]
fn create_context() -> Context {
    Context {
        nats_connection: NatsClient::new(None, || fetch_config(FDW_EXTENSION_NAME)),
        rt: tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("Failed to initialize Tokio runtime"),
    }
}
