# CHANGELOG

## [Unreleased]

### Fixed

* Fix PostgreSQL 16 compilation by selecting its `WAIT_EVENT_MQ_SEND` constant; the rename to `WAIT_EVENT_MESSAGE_QUEUE_SEND` starts with PostgreSQL 17.
* Run launcher dispatch tests inside PostgreSQL so Linux test executables do not link against unresolved backend logging symbols.
* Roll back a subscription callback that fails. The callback ran in a transaction that was committed whatever it returned, so rows it wrote before raising an error were kept. A commit that fails (a deferred constraint, for example) is now rolled back as well, instead of stopping the subscriber worker and losing the messages after it.
* Drop the subscriptions of a dropped extension. When `pgnats` was dropped and created again between two of the subscriber worker's status checks, the worker kept the subscriptions it had loaded from the old subscriptions table, so callbacks subscribed before the recreation kept being called. The worker now notices the new extension and reloads its subscriptions from the new table.
* Reject queued controls and NATS task messages from replaced subscriptions, retry failed restoration, and retain recreation commands until their creating transaction resolves. Reload committed foreign-server configuration with subscriptions. Restart PostgreSQL after installing this update because the internal control-message format changed.

## [2.2.0] - 2026-12-09

### Security

* Fix a permanent deadlock in the subscription API (GHSA-6prf-2g74-m883): the launcher no longer holds `pgnats_launcher_message_bus` across a blocking `shm_mq` send, and delivery is nonblocking and resumable.
* Bound per-worker mailbox and queue memory; reject overload with SQLSTATE `53400` instead of blocking or silently dropping control messages.
* Run subscription callbacks through a bounded lane with a separate reliable control lane, so a callback flood cannot starve subscribe/unsubscribe; Core NATS callbacks are at-most-once.
* Make re-entrant `nats_subscribe`/`nats_unsubscribe` from a callback nonblocking; overload returns an error instead of re-entering the deadlock.
* Bound `nats_request_*` waits with the new `pgnats.request_timeout_max_ms` setting (default 60 s, superuser-only); non-positive timeouts are rejected and larger values are clamped.
* Recover subscriber workers after a kill or configuration change and resubscribe without silent loss.

### Fixed

* Recover from partial `shm_mq` writes by retrying the same payload (`nowait`, `force_flush`) and popping only after success.
* Keep unrelated databases responsive while a callback is slow or blocked.
* Drain the launcher bus without head-of-line blocking and release the lock before sending.

### Added

* Deterministic black-box regression suite (`tests/deadlock`, `t00`–`t09`) covering the deadlock, saturation, partial sends, worker kill, callback flood, request timeout and missing-worker cases.

## [2.1.0] - 2026-12-04

### Fixed

* Adopt Luxms pgrx `v0.20.1.1` to accept packaged PostgreSQL compiler metadata and diagnostic flags while preserving ABI checks.
* Install matching Clang 17 and ICU development headers for MosOS packaging.
* Select `xid8` from the installed server's `TransactionId` width, fixing Astra builds that enabled it for Postgres Pro Standard (#34).
* Isolate Cargo output and PGRX configuration for each vendor, PostgreSQL version, and XID width across Astra, RPM, and ALT packages.

### Security

* Apply the separate rust-in-peace source review: enforce administrative and foreign-server permissions, and validate callback identity and ownership.
* Harden shared-memory queue boundaries, object buffering and cached connection reloads.
* Add a threat model, deployment guidance and regression coverage; see `docs/security/rust-in-peace-review.md`.

## [2.0.0] - 2026-12-03

### Security

* Update `rustls-webpki`, `webpki-roots`, `url`, and Tokio to address certificate trust, URL stack exhaustion, and I/O safety advisories.
* Force the serial `curve25519-dalek` backend on x86_64 to avoid RUSTSEC-2026-0620 while NATS authentication depends on the 4.x series. Version-only scanners still flag this dependency; builds must retain the Cargo configuration's backend flag.

### Changed

* Upgrade the Luxms pgrx fork and cargo-pgrx to 0.20.1, requiring Rust 1.99.1.
* Require PostgreSQL 15 or newer, default to PostgreSQL 15, and remove PostgreSQL 14 compatibility paths. Supported build features cover PostgreSQL 15–18.
* Build the CI cargo-pgrx tool from the same revision as the extension's lockfile.
* Add the extension upgrade path from 1.1.1 to 2.0.0; the SQL API and schema are unchanged.

## [1.1.1] - 2026-10-14

### Security

* Upgrade `async-nats` to 0.47 and refresh `rustls` and `rustls-webpki` to fix TLS handshake and certificate/CRL validation vulnerabilities.
* Update `tokio-postgres` and retain the `postgres-protocol` fixes for malformed PostgreSQL responses and excessive SCRAM iteration counts.
* Update both affected `rand` dependency versions and `time` to fix unsoundness and stack-exhaustion vulnerabilities.
* Update the test HTTP server to use patched `h2`, update `anyhow`, and use the Git CLI for build metadata to remove vulnerable `git2` code.

### Changed

* Raise the minimum supported Rust version to 1.88, as required by the updated dependencies.
* Add the extension upgrade path from 1.1.0 to 1.1.1; the SQL API and schema are unchanged.

## [1.1.0] - 2025-12-15

### Changed

* Changed `pgnats_version()` signature: The function providing version information has been updated to return a detailed table of build metadata instead of a single text string.

  * Old Signature: `pgnats_version() RETURNS TEXT`

  * New Signature: `pgnats_version() RETURNS TABLE (version TEXT, commit_date TEXT, short_commit TEXT, branch TEXT, last_tag TEXT)`

* Changed `nats_subscribe()` and `nats_unsubscribe()` signatures: The second parameter changed from function name (`TEXT`) to function OID (`OID`). Use `regproc` cast for convenience: `SELECT nats_subscribe('subject', 'my_function'::regproc);`

  * Old Signature: `nats_subscribe(subject TEXT, fn_name TEXT)`

  * New Signature: `nats_subscribe(subject TEXT, fn_oid OID)`

### Added (New Features)

* When a subscribed PostgreSQL function is dropped, this event trigger automatically removes the corresponding entry from the `pgnats.subscriptions` table, preventing background worker errors.
