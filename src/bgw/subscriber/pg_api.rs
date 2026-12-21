use pgrx::{pg_sys, PgSqlErrorCode, PgTryBuilder, Spi};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum PgInstanceStatus {
    Master,
    Replica,
}

#[derive(Debug)]
pub enum CallError {
    NotFound,
    Other(anyhow::Error),
}

pub fn fetch_status() -> PgInstanceStatus {
    // SAFETY: Calling Postgres backend function which takes no arguments,
    // has no side effects, and does not rely on any Rust-managed memory.
    // Safe as long as we are running inside a valid Postgres backend process.
    if unsafe { pgrx::pg_sys::RecoveryInProgress() } {
        PgInstanceStatus::Replica
    } else {
        PgInstanceStatus::Master
    }
}

pub fn fetch_subject_with_callbacks(table_name: &str) -> anyhow::Result<Vec<(String, String)>> {
    PgTryBuilder::new(|| {
        Spi::connect_mut(|client| {
            let sql = format!("SELECT subject, callback FROM {table_name}");
            let tuples = client.select(&sql, None, &[])?;
            let subject_callbacks: Vec<(String, String)> = tuples
                .into_iter()
                .filter_map(|tuple| {
                    let subject = tuple.get_by_name::<String, _>("subject");
                    let fn_oid = tuple.get_by_name::<String, _>("callback");

                    match (subject, fn_oid) {
                        (Ok(Some(subject)), Ok(Some(fn_oid))) => Some((subject, fn_oid)),
                        _ => None,
                    }
                })
                .collect();

            Ok(subject_callbacks)
        })
    })
    .catch_others(|e| match e {
        pgrx::pg_sys::panic::CaughtError::PostgresError(err) => Err(anyhow::anyhow!(
            "Code '{}': {}. ({:?})",
            err.sql_error_code(),
            err.message(),
            err.hint()
        )),
        _ => Err(anyhow::anyhow!("{e:?}")),
    })
    .execute()
}

pub fn insert_subject_callback(
    table_name: &str,
    subject: &str,
    fn_name: &str,
) -> anyhow::Result<()> {
    PgTryBuilder::new(|| {
        Spi::connect_mut(|client| {
            let sql = format!("INSERT INTO {table_name} VALUES ($1, $2)");
            let _ = client.update(&sql, None, &[subject.into(), fn_name.into()])?;

            Ok(())
        })
    })
    .catch_others(|e| match e {
        pgrx::pg_sys::panic::CaughtError::PostgresError(err) => Err(anyhow::anyhow!(
            "Code '{}': {}. ({:?})",
            err.sql_error_code(),
            err.message(),
            err.hint()
        )),
        _ => Err(anyhow::anyhow!("{e:?}")),
    })
    .execute()
}

pub fn delete_subject_callback(
    table_name: &str,
    subject: &str,
    callback: &str,
) -> anyhow::Result<()> {
    PgTryBuilder::new(|| {
        Spi::connect_mut(|client| {
            let sql = format!("DELETE FROM {table_name} WHERE subject = $1 AND callback = $2",);
            let _ = client.update(&sql, None, &[subject.into(), callback.into()])?;

            Ok(())
        })
    })
    .catch_others(|e| match e {
        pgrx::pg_sys::panic::CaughtError::PostgresError(err) => Err(anyhow::anyhow!(
            "Code '{}': {}. ({:?})",
            err.sql_error_code(),
            err.message(),
            err.hint()
        )),
        _ => Err(anyhow::anyhow!("{e:?}")),
    })
    .execute()
}

pub fn call_function(callback: &str, data: &[u8]) -> Result<(), CallError> {
    PgTryBuilder::new(|| {
        Spi::connect_mut(|client| {
            // Resolve text as a PostgreSQL function signature, never as SQL.
            // Recheck ownership for persisted subscriptions and owner changes.
            let signature = format!("{callback}(pg_catalog.bytea)");
            let oid = Spi::get_one_with_args::<pgrx::pg_sys::Oid>(
                "SELECT pg_catalog.to_regprocedure($1)::pg_catalog.oid",
                &[signature.into()],
            )
            .map_err(|err| CallError::Other(err.into()))?
            .ok_or(CallError::NotFound)?;
            let name = crate::utils::resolve_bytea_name(oid)
                .map_err(CallError::Other)?
                .ok_or(CallError::NotFound)?;
            let sql = format!("SELECT {name}($1)");
            let _ = client
                .update(&sql, None, &[data.into()])
                .map_err(|err| CallError::Other(err.into()))?;
            Ok(())
        })
    })
    .catch_others(|e| match e {
        pgrx::pg_sys::panic::CaughtError::PostgresError(err) => {
            if err.sql_error_code() == PgSqlErrorCode::ERRCODE_UNDEFINED_FUNCTION {
                Err(CallError::NotFound)
            } else {
                Err(CallError::Other(anyhow::anyhow!(
                    "Code '{}': {}. ({:?})",
                    err.sql_error_code(),
                    err.message(),
                    err.hint()
                )))
            }
        }
        _ => Err(CallError::Other(anyhow::anyhow!("{e:?}"))),
    })
    .execute()
}

/// Runs `body` in a transaction of its own: commits when it returns `Ok`, and
/// aborts its transactional database writes when it returns `Err` or when the
/// commit itself fails (a deferred constraint, for example).
/// Nontransactional effects such as NATS publishes and sequence increments are not undone.
///
/// `BackgroundWorker::transaction` commits whatever the body returns, so a
/// callback that wrote rows and then raised an error had those rows committed.
///
/// `body` must catch its own PostgreSQL errors (as `call_function` does): an
/// error caught inside a transaction leaves it unusable for anything but abort.
/// Returned values must remain valid after the transaction ends, such as
/// Rust-owned strings and collections, rather than transaction-context pointers.
pub fn run_in_transaction<T>(body: impl FnOnce() -> Result<T, CallError>) -> Result<T, CallError> {
    // SAFETY: called on the worker's main thread, outside any transaction.
    unsafe {
        pg_sys::SetCurrentStatementStartTimestamp();
        pg_sys::StartTransactionCommand();
        pg_sys::PushActiveSnapshot(pg_sys::GetTransactionSnapshot());
    }

    let value = match body() {
        Ok(value) => value,
        Err(err) => {
            // SAFETY: the error was caught and flushed; aborting cleans up what
            // the failed call left behind (SPI stack, snapshots, locks).
            unsafe { pg_sys::AbortCurrentTransaction() };
            return Err(err);
        }
    };

    let committed = PgTryBuilder::new(|| {
        // SAFETY: the body succeeded, so the snapshot it was given is on top.
        unsafe {
            pg_sys::PopActiveSnapshot();
            pg_sys::CommitTransactionCommand();
        }
        Ok(())
    })
    .catch_others(|e| match e {
        pgrx::pg_sys::panic::CaughtError::PostgresError(err) => {
            Err(CallError::Other(anyhow::anyhow!(
                "commit failed: Code '{}': {}",
                err.sql_error_code(),
                err.message()
            )))
        }
        _ => Err(CallError::Other(anyhow::anyhow!("commit failed: {e:?}"))),
    })
    .execute();

    if committed.is_err() {
        // SAFETY: as after a failed body; this is what PostgresMain does after
        // an error raised during commit.
        unsafe { pg_sys::AbortCurrentTransaction() };
    }
    committed.map(|()| value)
}
