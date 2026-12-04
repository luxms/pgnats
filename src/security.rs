use pgrx::{pg_sys, PgSqlErrorCode, Spi};

/// Worker configuration and callbacks execute with a privileged server identity.
pub(crate) fn require_superuser() {
    // SAFETY: called on the PostgreSQL backend thread with an active user context.
    if !unsafe { pg_sys::superuser() } {
        pgrx::ereport!(
            pgrx::PgLogLevel::ERROR,
            PgSqlErrorCode::ERRCODE_INSUFFICIENT_PRIVILEGE,
            "pgnats subscription and configuration management requires superuser"
        );
    }
}

pub(crate) fn check_server_access(server_oid: Option<pg_sys::Oid>) {
    // Check the current effective role on every call, including cached clients.
    // A missing server has no ACL to grant access to the localhost fallback.
    // SAFETY: called on the PostgreSQL backend thread.
    if !unsafe { pg_sys::superuser() } {
        let allowed = server_oid.is_some_and(|server| {
            Spi::get_one_with_args::<bool>(
                "SELECT pg_catalog.has_server_privilege(current_user, $1::pg_catalog.oid, 'USAGE')",
                &[server.into()],
            )
            .is_ok_and(|allowed| allowed == Some(true))
        });
        if !allowed {
            pgrx::ereport!(
                pgrx::PgLogLevel::ERROR,
                PgSqlErrorCode::ERRCODE_INSUFFICIENT_PRIVILEGE,
                "USAGE on the configured pgnats foreign server is required"
            );
        }
    }
}
