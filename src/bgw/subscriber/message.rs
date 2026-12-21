use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::config::Config;

#[derive(Serialize, Deserialize)]
pub enum SubscriberMessage {
    NewConfig {
        extension_oid: u32,
        origin_xid: u64,
        config: Config,
    },
    Subscribe {
        extension_oid: u32,
        origin_xid: u64,
        subject: String,
        fn_name: String,
    },
    Unsubscribe {
        extension_oid: u32,
        origin_xid: u64,
        subject: String,
        fn_name: String,
    },
    #[cfg(any(test, feature = "pg_test"))]
    ChangeStatus { is_master: bool },
}

pub(super) enum InternalWorkerMessage {
    Subscribe {
        extension_oid: u32,
        register: bool,
        subject: String,
        fn_name: String,
    },
    Unsubscribe {
        extension_oid: u32,
        subject: Arc<str>,
        fn_name: Arc<str>,
    },
    CallbackCall {
        generation: u64,
        subject: Arc<str>,
        data: Arc<[u8]>,
    },
    UnsubscribeSubject {
        generation: u64,
        subject: Arc<str>,
        reason: String,
    },
}
