use serde::{Deserialize, Serialize};

use crate::config::Config;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum ExtensionStatus {
    Exist,
    NoExtension,
    NoForeignServer,
}

/// Control requests carry the extension instance that admitted them. The launcher
/// preserves this identity so workers can reject requests queued before recreation.
/// The originating full transaction ID distinguishes an uncommitted new instance
/// from a stale instance when the worker's catalog snapshot does not match yet.
#[derive(Debug, Serialize, Deserialize)]
pub enum LauncherMessage {
    DbExtensionStatus {
        db_oid: u32,
        status: ExtensionStatus,
    },
    NewConfig {
        db_oid: u32,
        extension_oid: u32,
        origin_xid: u64,
        config: Config,
    },
    Subscribe {
        db_oid: u32,
        extension_oid: u32,
        origin_xid: u64,
        subject: String,
        fn_name: String,
    },
    Unsubscribe {
        db_oid: u32,
        extension_oid: u32,
        origin_xid: u64,
        subject: String,
        fn_name: String,
    },
    SubscriberExit {
        db_oid: u32,
        reason: Result<(), String>,
    },
    ForeignServerDropped {
        db_oid: u32,
    },
    #[cfg(any(test, feature = "pg_test"))]
    ChangeStatus {
        db_oid: u32,
        master: bool,
    },
}

impl LauncherMessage {
    /// The database OID this message targets, used for per-worker backpressure
    /// routing during dispatch.
    pub fn db_oid(&self) -> u32 {
        match self {
            LauncherMessage::DbExtensionStatus { db_oid, .. }
            | LauncherMessage::NewConfig { db_oid, .. }
            | LauncherMessage::Subscribe { db_oid, .. }
            | LauncherMessage::Unsubscribe { db_oid, .. }
            | LauncherMessage::SubscriberExit { db_oid, .. }
            | LauncherMessage::ForeignServerDropped { db_oid } => *db_oid,
            #[cfg(any(test, feature = "pg_test"))]
            LauncherMessage::ChangeStatus { db_oid, .. } => *db_oid,
        }
    }

    /// Whether this message drives worker registration/shutdown (and so is
    /// always dispatched) rather than a delivery control (which is subject to
    /// per-worker backpressure and may be deferred).
    pub fn is_lifecycle(&self) -> bool {
        matches!(
            self,
            LauncherMessage::DbExtensionStatus { .. }
                | LauncherMessage::SubscriberExit { .. }
                | LauncherMessage::ForeignServerDropped { .. }
        )
    }
}
