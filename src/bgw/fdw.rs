use pgrx::{extension_sql, pg_extern, pg_sys as sys, PgLwLock};

use crate::{
    bgw::{
        launcher::{message::LauncherMessage, send_message_to_launcher_with_retry},
        ring_queue::RingQueue,
        LAUNCHER_MESSAGE_BUS,
    },
    config::parse_config,
    error,
};

extension_sql!(
    r#"
    CREATE FOREIGN DATA WRAPPER pgnats_fdw VALIDATOR pgnats_fdw_validator;
    -- CREATE SERVER nats_fdw_server FOREIGN DATA WRAPPER pgnats_fdw OPTIONS (host 'localhost', port '4222');
    "#,
    name = "create_fdw",
    requires = [pgnats_fdw_validator]
);

extension_sql!(
    r#"
    CREATE FUNCTION pgnats.enforce_single_pgnats_fdw_server()
    RETURNS event_trigger
    LANGUAGE plpgsql
    AS $$
    DECLARE
        fdw_count int;
    BEGIN
        SELECT COUNT(*) INTO fdw_count
        FROM pg_foreign_server s
        JOIN pg_foreign_data_wrapper f ON f.oid = s.srvfdw
        WHERE f.fdwname = 'pgnats_fdw';

        IF fdw_count > 1 THEN
            RAISE EXCEPTION 'Only one server with FDW pgnats_fdw is allowed.';
        END IF;
    END;
    $$;

    CREATE EVENT TRIGGER enforce_single_pgnats_fdw_server_trigger
    ON ddl_command_end
    WHEN TAG IN ('CREATE SERVER')
    EXECUTE FUNCTION pgnats.enforce_single_pgnats_fdw_server();
    "#,
    name = "create_event_trigger_for_enforce_single_pgnats_fdw_server",
    requires = ["create_subscriptions_table"]
);

#[pg_extern]
fn pgnats_fdw_validator(options: Vec<String>, oid: sys::Oid) {
    fdw_validator(&LAUNCHER_MESSAGE_BUS, options, oid);
}

pub fn fdw_validator<const N: usize>(
    launcher_bus: &PgLwLock<RingQueue<N>>,
    options: Vec<String>,
    oid: sys::Oid,
) {
    crate::security::require_superuser();
    if oid == sys::ForeignServerRelationId {
        let options = options
            .iter()
            .filter_map(|opt| opt.split_once('='))
            .map(|(k, v)| (k.into(), v.into()))
            .collect();

        let config = parse_config(&options);
        let (extension_oid, origin_xid) =
            crate::utils::extension_control_identity().unwrap_or_else(|err| pgrx::error!("{err}"));

        if let Err(err) = send_message_to_launcher_with_retry(
            launcher_bus,
            LauncherMessage::NewConfig {
                extension_oid,
                origin_xid,
                // SAFETY: `MyDatabaseId` is a Postgres backend global which is initialized
                // before extension code is executed. Postgres backends are single-threaded,
                // and this variable is immutable after initialization.
                db_oid: unsafe { sys::MyDatabaseId }.to_u32(),
                config,
            },
            std::time::Duration::from_secs(5),
        ) {
            error!("{err:?}");
        }
    }
}
