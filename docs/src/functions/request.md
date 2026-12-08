# Request

```sql
-- Request binary data from NATS (wait for response with timeout in ms)
SELECT nats_request_binary('sub.ject', 'binary request'::bytea, 1000);

-- Request text from NATS (wait for response with timeout in ms)
SELECT nats_request_text('sub.ject', 'text request', 1000);

-- Request JSON from NATS (wait for response with timeout in ms)
SELECT nats_request_json('sub.ject', '{"query": "value"}'::json, 1000);

-- Request binary JSON (JSONB) from NATS (wait for response with timeout in ms)
SELECT nats_request_jsonb('sub.ject', '{"query": "value"}'::jsonb, 1000);
```

## Timeout semantics

The `timeout` argument is an `integer` number of milliseconds and is
**bounded** to prevent a request from blocking the backend indefinitely:

- `timeout <= 0` is rejected with an error.
- `timeout` greater than `pgnats.request_timeout_max_ms` is clamped down to
  that cap.
- `timeout IS NULL` is also bounded by `pgnats.request_timeout_max_ms`.
- On expiry a clear error is returned instead of an indefinite wait.

The cap is controlled by the `pgnats.request_timeout_max_ms` GUC (default
`60000`, i.e. 60 seconds; superuser-only). See
[Configuration](../configuration.md#request-timeout-cap).
