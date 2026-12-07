use pgrx::{
    bgworkers::{BackgroundWorkerBuilder, BgWorkerStartTime},
    pg_shmem_init,
    prelude::*,
    PgLwLock,
};

use crate::{bgw::ring_queue::RingQueue, constants::EXTENSION_NAME};

pub mod fdw;
pub mod launcher;
pub mod notification;
pub mod pgrx_wrappers;
pub mod ring_queue;
pub mod subscriber;

pub const SUBSCRIPTIONS_TABLE_NAME: &str = "pgnats.subscriptions";
pub const LAUNCHER_ENTRY_POINT: &str = "background_worker_launcher_entry_point";
pub const SUBSCRIBER_ENTRY_POINT: &str = "background_worker_subscriber_entry_point";

pub const MESSAGE_BUS_SIZE: usize = 0x10000;
pub const DSM_SIZE: usize = MESSAGE_BUS_SIZE >> 3;

/// Round `value` up to PostgreSQL's maximum alignment (`MAXIMUM_ALIGNOF`),
/// returning `None` on overflow.
fn maxalign(value: usize) -> Option<usize> {
    // MAXIMUM_ALIGNOF is a power of two on every supported platform.
    let align = pgrx::pg_sys::MAXIMUM_ALIGNOF as usize;
    let mask = align - 1;
    value.checked_add(mask).map(|v| v & !mask)
}

/// The size to pass to `shm_mq_create` for a queue with at least `requested`
/// bytes of capacity. Always at least `shm_mq_minimum_size`, and rounded up to
/// `MAXIMUM_ALIGNOF` so `shm_mq_create`'s internal `MAXALIGN_DOWN` does not
/// shrink it.
///
/// This replaces the old `min(requested, shm_mq_minimum_size)`, which collapsed
/// the queue to an 8-byte usable ring.
pub fn shm_mq_queue_size(requested: usize) -> anyhow::Result<usize> {
    let aligned =
        maxalign(requested).ok_or_else(|| anyhow::anyhow!("requested queue size overflow"))?;

    // SAFETY: `shm_mq_minimum_size` is a backend global initialized before
    // extension code runs and immutable thereafter.
    let minimum = unsafe { pgrx::pg_sys::shm_mq_minimum_size };

    Ok(aligned.max(minimum))
}

/// The size of the `shm_mq` header (`MAXALIGN(offsetof(shm_mq, mq_ring))`).
///
/// pgrx binds `shm_mq` as an opaque type (`size_of::<shm_mq>() == 0`), so the
/// header cannot be measured with `size_of`; it is recovered from
/// `shm_mq_minimum_size`, which equals `header + MAXIMUM_ALIGNOF`.
fn shm_mq_header_size() -> usize {
    // SAFETY: `shm_mq_minimum_size` is a backend global initialized before
    // extension code runs and immutable thereafter.
    let minimum = unsafe { pgrx::pg_sys::shm_mq_minimum_size };
    let align = pgrx::pg_sys::MAXIMUM_ALIGNOF as usize;
    minimum.saturating_sub(align)
}

/// The DSM segment size needed to host a `shm_mq` sized by
/// [`shm_mq_queue_size`], using checked arithmetic and a hard cap.
///
/// `shm_mq_queue_size` is the total `shm_mq` size and already includes its
/// header (it is at least `shm_mq_minimum_size`). The segment additionally
/// covers the `shm_mq` header explicitly (so the requested ring survives
/// `shm_mq_create`'s internal `MAXALIGN_DOWN`) plus a fixed DSM control-header
/// margin.
pub fn dsm_queue_size(requested: usize) -> anyhow::Result<usize> {
    // Conservative margin for DSM control-header overhead; comfortably exceeds
    // the real `shm_mq` header (~56 bytes on 64-bit).
    const DSM_CONTROL_OVERHEAD: usize = 64;
    // Hard cap to refuse absurd allocations.
    const MAX_DSM_QUEUE_SIZE: usize = 16 << 20;

    let total = shm_mq_queue_size(requested)?
        .checked_add(shm_mq_header_size())
        .and_then(|v| v.checked_add(DSM_CONTROL_OVERHEAD))
        .ok_or_else(|| anyhow::anyhow!("DSM queue size overflow"))?;

    if total > MAX_DSM_QUEUE_SIZE {
        anyhow::bail!("requested DSM queue size {total} exceeds cap {MAX_DSM_QUEUE_SIZE}");
    }

    Ok(total)
}

extension_sql!(
    r#"
    CREATE SCHEMA IF NOT EXISTS pgnats;

    CREATE TABLE IF NOT EXISTS pgnats.subscriptions (
        subject TEXT NOT NULL,
        callback TEXT NOT NULL,
        UNIQUE(subject, callback)
    );
    "#,
    name = "create_subscriptions_table",
);

extension_sql!(
    r#"
    CREATE OR REPLACE FUNCTION pgnats.cleanup_subscriptions_on_drop()
    RETURNS event_trigger AS $$
    DECLARE
        obj record;
        clean_name TEXT;
    BEGIN
        FOR obj IN
            SELECT * FROM pg_event_trigger_dropped_objects()
        LOOP
            IF obj.object_type = 'function' THEN
                clean_name := split_part(obj.object_identity, '(', 1);
                DELETE FROM pgnats.subscriptions
                WHERE callback = clean_name;
            END IF;
        END LOOP;
    END;
    $$ LANGUAGE plpgsql;

    CREATE EVENT TRIGGER pgnats_on_drop_function
    ON sql_drop
    WHEN TAG IN ('DROP FUNCTION')
    EXECUTE FUNCTION pgnats.cleanup_subscriptions_on_drop();
    "#,
    name = "delete_function_from_subscriptions_table",
    requires = ["create_subscriptions_table"]
);

// SAFETY: this extension owns the unique, namespaced shared-memory lock name.
pub static LAUNCHER_MESSAGE_BUS: PgLwLock<RingQueue<MESSAGE_BUS_SIZE>> =
    unsafe { PgLwLock::new(c"pgnats_launcher_message_bus") };

pub fn init_background_worker_launcher() {
    pg_shmem_init!(LAUNCHER_MESSAGE_BUS);

    BackgroundWorkerBuilder::new("PGNats Background Worker Launcher")
        .set_function(LAUNCHER_ENTRY_POINT)
        .set_library(EXTENSION_NAME)
        .enable_spi_access()
        .set_start_time(BgWorkerStartTime::ConsistentState)
        .set_restart_time(Some(std::time::Duration::from_secs(20)))
        .set_type("pgnats_bgw_launcher")
        .load();
}
