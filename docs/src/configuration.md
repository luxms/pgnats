# Configuration

To configure the NATS connection, you need to create a Foreign Server:

```sql
CREATE SERVER nats_fdw_server FOREIGN DATA WRAPPER pgnats_fdw OPTIONS (
    --  IP/hostname of the NATS message server (default: 127.0.0.1)
    host 'localhost',

    -- TCP port for NATS connections (default: 4222)
    port '4222',

    -- Internal command buffer size in messages (default: 128)
    capacity '128',

    -- Path to the CA (Certificate Authority) certificate used to verify the NATS server certificate (default: unset, required for TLS)
    tls_ca_path '/path/ca',

    --  Path to the client certificate for mutual TLS authentication (default: unset; optional unless server requires client auth)
    tls_cert_path '/path/cert',

    -- Path to the client private key corresponding to nats.tls.cert (default: unset; required if nats.tls.cert is set)
    tls_key_path '/path/key',

    -- Name of the NATS subject for sending role change notifications (e.g., when the Postgres instance transitions between master and replica)
    notify_subject 'my.subject'

    -- URL of the Patroni REST API used to retrieve the current Postgres instance name.
    -- This is required when sending role change notifications (e.g., when the Postgres instance transitions between master and replica)
    patroni_url 'http://localhost:8008/patroni'
);
```

## Request timeout cap

The `nats_request_*` functions cap how long they wait for a reply so a request
cannot block a backend indefinitely. The cap is a superuser-only GUC:

| GUC | Default | Meaning |
|---|---|---|
| `pgnats.request_timeout_max_ms` | `60000` | Upper bound, in milliseconds, for every `nats_request_*` call |

```sql
-- Show the current cap.
SHOW pgnats.request_timeout_max_ms;

-- Superusers can raise or lower it (session-scoped via set_config).
SET pgnats.request_timeout_max_ms = 30000;
```

Only superusers can change this value, so a role granted `USAGE` on the foreign
server cannot raise its own request-timeout cap. Timeouts are interpreted as
follows: `<= 0` is rejected, values above the cap are clamped down to it, and a
`NULL` timeout is bounded by the cap as well.

> [!NOTE]
> The runtime wait for a reply is not interruptible by `pg_cancel_backend` or
> `statement_timeout` while it is in progress; a cancel is honored at the edges
> of the wait (before it starts and after it returns). The cap above is the
> bound that makes this acceptable.

## Notification payload example

```json
{
  "status": "Master",
  "listen_adresses": ["127.0.0.1", "127.0.0.2"],
  "port": 5432,
  "name": "pg-instance-01"
}
```

```json
{
  "status": "Replica",
  "listen_adresses": ["127.0.0.1"],
  "port": 5432,
  "name": null
}
```
