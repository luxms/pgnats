#[cfg(any(test, feature = "pg_test"))]
#[pgrx::prelude::pg_schema]
mod tests {
    use pgrx::{pg_test, Spi};

    #[pg_test]
    fn test_worker_management_requires_superuser() {
        Spi::run(r#"
            CREATE ROLE pgnats_denied;
            CREATE FUNCTION public.pgnats_security_callback(bytea) RETURNS void
                LANGUAGE sql AS 'SELECT';
            SET LOCAL ROLE pgnats_denied;
            DO $$ BEGIN
                BEGIN
                    PERFORM nats_subscribe('security.test', 'public.pgnats_security_callback(bytea)'::regprocedure::oid);
                    RAISE EXCEPTION 'subscribe unexpectedly allowed';
                EXCEPTION WHEN insufficient_privilege THEN NULL; END;
                BEGIN
                    PERFORM nats_unsubscribe('security.test', 'public.pgnats_security_callback(bytea)'::regprocedure::oid);
                    RAISE EXCEPTION 'unsubscribe unexpectedly allowed';
                EXCEPTION WHEN insufficient_privilege THEN NULL; END;
                BEGIN
                    PERFORM pgnats_fdw_validator(ARRAY['host=127.0.0.1'], 'pg_foreign_server'::regclass::oid);
                    RAISE EXCEPTION 'validator unexpectedly allowed';
                EXCEPTION WHEN insufficient_privilege THEN NULL; END;
            END $$;
            RESET ROLE;
        "#).unwrap();
    }

    #[pg_test]
    fn test_server_usage_rechecked_after_role_change_and_revoke() {
        // The isolated test server has no production launcher. Disable only the
        // DDL validator for this transaction to set up its server catalog row.
        Spi::run(
            r#"
            CREATE ROLE pgnats_allowed;
            CREATE ROLE pgnats_no_usage;
            CREATE SCHEMA pgnats_shadow AUTHORIZATION pgnats_allowed;
            CREATE VIEW pgnats_shadow.pg_foreign_server AS
                SELECT * FROM pg_catalog.pg_foreign_server WHERE false;
            CREATE VIEW pgnats_shadow.pg_foreign_data_wrapper AS
                SELECT * FROM pg_catalog.pg_foreign_data_wrapper WHERE false;
            GRANT SELECT ON ALL TABLES IN SCHEMA pgnats_shadow TO pgnats_allowed;
            ALTER FOREIGN DATA WRAPPER pgnats_fdw NO VALIDATOR;
            CREATE SERVER pgnats_security_server FOREIGN DATA WRAPPER pgnats_fdw
                OPTIONS (host '127.0.0.1', port '4222');
            GRANT USAGE ON FOREIGN SERVER pgnats_security_server TO pgnats_allowed;
            SET LOCAL ROLE pgnats_allowed;
            SET LOCAL search_path = pgnats_shadow, pg_catalog, public;
            SELECT nats_publish_text('security.allowed', 'allowed');
            RESET ROLE;
            SET LOCAL ROLE pgnats_no_usage;
            DO $$ BEGIN
                BEGIN
                    PERFORM nats_publish_text('security.denied', 'denied');
                    RAISE EXCEPTION 'cached connection bypassed role check';
                EXCEPTION WHEN insufficient_privilege THEN NULL; END;
            END $$;
            RESET ROLE;
            REVOKE USAGE ON FOREIGN SERVER pgnats_security_server FROM pgnats_allowed;
            SET LOCAL ROLE pgnats_allowed;
            DO $$ BEGIN
                BEGIN
                    PERFORM nats_get_server_info();
                    RAISE EXCEPTION 'cached connection bypassed revocation';
                EXCEPTION WHEN insufficient_privilege THEN NULL; END;
            END $$;
            RESET ROLE;
        "#,
        )
        .unwrap();
    }

    #[pg_test]
    fn test_no_server_fallback_denied_to_regular_role() {
        Spi::run(
            r#"
            CREATE ROLE pgnats_no_server;
            SET LOCAL ROLE pgnats_no_server;
            DO $$ BEGIN
                BEGIN
                    PERFORM nats_get_server_info();
                    RAISE EXCEPTION 'localhost fallback unexpectedly allowed';
                EXCEPTION WHEN insufficient_privilege THEN NULL; END;
            END $$;
            RESET ROLE;
        "#,
        )
        .unwrap();
    }

    #[pg_test]
    fn test_callback_identity_and_owner_rechecked() {
        use crate::{bgw::subscriber::pg_api::call_function, utils::resolve_bytea_name};

        Spi::run(
            r#"
            CREATE ROLE pgnats_callback_owner;
            CREATE TABLE public.pgnats_callback_result(value text);
            CREATE FUNCTION public."PgnatsCallback"(bytea) RETURNS void LANGUAGE sql
                AS $$ INSERT INTO public.pgnats_callback_result VALUES ('quoted') $$;
            CREATE FUNCTION public.pgnatscallback(bytea) RETURNS void LANGUAGE sql
                AS $$ INSERT INTO public.pgnats_callback_result VALUES ('lowercase') $$;
        "#,
        )
        .unwrap();
        let oid = Spi::get_one::<pgrx::pg_sys::Oid>(
            "SELECT 'public.\"PgnatsCallback\"(bytea)'::regprocedure::oid",
        )
        .unwrap()
        .unwrap();
        let name = resolve_bytea_name(oid).unwrap().unwrap();
        call_function(&name, b"safe").unwrap();
        assert_eq!(
            Spi::get_one::<String>("SELECT value FROM public.pgnats_callback_result").unwrap(),
            Some("quoted".into())
        );

        Spi::run(r#"ALTER FUNCTION public."PgnatsCallback"(bytea) OWNER TO pgnats_callback_owner"#)
            .unwrap();
        assert!(resolve_bytea_name(oid).is_err());
        assert!(call_function(&name, b"safe").is_err());
        assert_eq!(
            Spi::get_one::<i64>("SELECT count(*) FROM public.pgnats_callback_result").unwrap(),
            Some(1)
        );

        Spi::run(r#"
            CREATE SCHEMA pgnats_untrusted AUTHORIZATION pgnats_callback_owner;
            CREATE FUNCTION pgnats_untrusted.callback(bytea) RETURNS void LANGUAGE sql AS 'SELECT';
            CREATE FUNCTION public.pgnats_out_only(OUT value bytea) LANGUAGE sql AS $$ SELECT ''::bytea $$;
        "#).unwrap();
        for signature in [
            "pgnats_untrusted.callback(bytea)",
            "public.pgnats_out_only()",
        ] {
            let oid = Spi::get_one_with_args::<pgrx::pg_sys::Oid>(
                "SELECT $1::regprocedure::oid",
                &[signature.into()],
            )
            .unwrap()
            .unwrap();
            assert!(resolve_bytea_name(oid).is_err());
        }
    }
}
