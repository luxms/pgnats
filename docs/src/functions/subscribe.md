# Subscribe

> [!WARNING]
> The specified PostgreSQL function **must accept a single argument of type `bytea`**, which contains the message payload from NATS.

```sql
-- Subscribe a PostgreSQL function to a NATS subject
SELECT nats_subscribe('events.user.created', 'schema.handle_user_created'::regproc);

-- Multiple functions can be subscribed to the same subject
SELECT nats_subscribe('events.user.created', 'schema.log_user_created'::regproc);

-- Unsubscribe a specific PostgreSQL function from a NATS subject
SELECT nats_unsubscribe('events.user.created', 'schema.handle_user_created'::regproc);
```

# Delivery guarantees

- **Core NATS is at-most-once.** Incoming messages are pushed onto a bounded
  callback lane (256 messages by default, see
  `CALLBACK_CHANNEL_CAPACITY` in `src/bgw/subscriber/channel.rs`). When the
  lane is full — for example under a callback flood while a slow callback is
  running — the excess messages are **dropped and counted** (logged as
  `Dropped N callback(s)` in the subscriber worker's log), never buffered
  without bound and never blocking the subscription task. For exactly-once or
  persistent delivery use a JetStream consumer.
- **Control is reliable and served before callbacks.** Subscribe, unsubscribe,
  config-change and shutdown messages travel on a separate control lane, so a
  callback flood cannot starve control processing.
- **`nats_subscribe` / `nats_unsubscribe` are asynchronous.** A successful call
  means the request was *submitted* to the launcher, not that the subscription
  was installed before the call returned. A subscribe made from *inside* a
  callback function is submitted via a nonblocking path; if the launcher bus is
  full it returns a clear overload error (SQLSTATE `53400`) rather than
  blocking the worker.

# Subscription Architecture

[Subscription Architecture](../bgw_sub.svg)
