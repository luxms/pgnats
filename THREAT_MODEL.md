# Threat Model: pgnats

## 1. System context

pgnats is a Rust PostgreSQL extension connecting SQL callers and per-database
background workers to NATS, JetStream KV and object stores. The review baseline
is `eb2a09b` (PR #32), using Luxms pgrx 0.20.1 and PostgreSQL 15–18. The latest
local release tag is `v1.1.1`; the permission and queue paths reviewed here are
present in that release, rather than introduced by the pgrx migration.

Target layer: **API-contract / library**, with a protocol/state-machine
subsurface (subscription lifecycle) and a binary IPC subsurface. Primary
method: authorization and lifecycle invariant review, followed by focused
regression tests. Scope: 35 Rust files, SQL installation/upgrade definitions,
dependency configuration and CI. `src/bgw/run.rs` is not compiled by `bgw/mod.rs`.

## 2. Assets

| asset | description | sensitivity |
|---|---|---|
| Database authority | SQL privileges, data and worker execution identity | critical |
| Broker authority | NATS subjects, KV/object data and configured credentials | high |
| Host process integrity | Native PostgreSQL processes and shared memory | critical |
| Availability | Database backends, launcher and subscriber progress | high |

## 3. Entry points & trust boundaries

| entry_point | description | trust_boundary | reachable_assets |
|---|---|---|---|
| SQL NATS API | `src/api/{nats,macros}.rs`, cached client | authenticated SQL role → configured broker identity | Broker authority |
| Subscription management | subscribe/unsubscribe, callback resolution, worker SPI | SQL caller and function owner → privileged worker | Database authority, Availability |
| FDW configuration | SQL validator, server options, TLS and Patroni settings | SQL/DDL caller → worker configuration and outbound connections | Broker authority, Database authority |
| Broker responses | messages, JSON and object metadata | broker/subject writer → backend memory and registered callback | Host process integrity, Availability, Database authority |
| Shared-memory IPC | ring queue and DSM/shm_mq wrappers | SQL-controlled message lengths → launcher and subscriber processes | Host process integrity, Availability |
| Build pipeline | Cargo.lock, Luxms pgrx pin, Rust toolchain installer | dependency/toolchain publisher → native extension | Host process integrity |

## 4. Threats

This table describes baseline residual threats; individual findings and fixes
are recorded separately in `docs/security/rust-in-peace-review.md`.

| id | threat | actor | surface | asset | impact | likelihood | status | controls | evidence |
|---|---|---|---|---|---|---|---|---|---|
| T1 | SQL callers cross into a stronger worker identity | remote_auth | Subscription management | Database authority | critical | possible | unmitigated | installation requires superuser; this does not restrict later calls | |
| T2 | Callers redirect privileged connections or reuse broker credentials without authorization | remote_auth | FDW configuration, SQL NATS API | Broker authority, Database authority | high | possible | partially_mitigated | PostgreSQL DDL ownership checks; NATS broker permissions | |
| T3 | Malformed or misleading broker data disrupts a backend or reaches privileged application code | remote_auth | Broker responses | Availability, Database authority | high | possible | partially_mitigated | Rust decoding errors; application callback validation; optional TLS | |
| T4 | IPC boundary cases corrupt memory or prevent worker progress | remote_auth | Shared-memory IPC | Host process integrity, Availability | high | possible | partially_mitigated | LWLocks, bounded queue, Postgres DSM APIs | |
| T5 | Compromised or vulnerable build inputs affect the extension | supply_chain | Build pipeline | Host process integrity | critical | rare | partially_mitigated | locked dependencies, pinned pgrx revision, toolchain checksum | RUSTSEC-2026-0620 (serial backend mitigation in PR #32) |

## 5. Deprioritized

| threat | reason |
|---|---|
| Broad byte fuzzing of the whole extension | Most important boundary is authorization, not a standalone byte parser; PostgreSQL FFI requires a host-aware harness |
| SQL injection through message data | Callback data and subscription values use SPI parameters; callback identifiers require separate review |
| Local path traversal through object names | Object-store names are broker keys, not local file paths |
| Operator-selected endpoints and TLS files alone | Operators deliberately configure these; bypassing configuration authorization remains in scope |
| Generic traffic-volume exhaustion | No claim of a novel vulnerability without amplification or a violated invariant |

## 6. Open questions

- Which application roles should receive NATS server USAGE and which subjects
  should the broker allow those shared credentials to access?
- Are existing subscriptions owned by non-superuser roles? They need review
  before enabling privileged background execution.
- Are TLS and broker authentication required in each deployment? Defaults are
  local plaintext; deployment controls were not inspected.
- What PostgreSQL and Postgres Pro configurations run in production? Local
  evidence does not establish Linux CI or vendor runtime compatibility.

## 7. Provenance

- mode: bootstrap
- date: 2026-12-03
- target: https://github.com/luxms/pgnats @ eb2a09b61f0749267b85243de2eff6f03d1365af
- inputs: local source/history, GitHub advisory metadata, PR #32 dependency audit
- owner: unset
- method: rust-in-peace `threat-model`, `vuln-scan`, `triage`, Rust review extras
  and false-positive rules at `8ab2c21482874e74999fd58ea88144da40e9bde8`.
- Public repository advisories returned no entries. Dependabot had no open
  alerts; RustSec results and their limitations are separate evidence.

## 8. Recommended mitigations

| mitigation | threat_ids | closes_class | effort |
|---|---|---|---|
| Enforce authorization before privileged worker messages and revalidate callback identity at execution | T1,T2 | partial | M |
| Check server access on every SQL operation, including cached connections | T2 | partial | M |
| Avoid trusting remote size hints for eager allocation and validate callback payloads | T3 | partial | S |
| Encode ring/DSM bounds and ownership invariants and test boundary transitions | T4 | partial | M |
| Keep locked dependency audits and review toolchain provenance | T5 | partial | S |

## 9. Target capabilities

| capability | present | evidence |
|---|---|---|
| inbound_c_abi | yes | pgrx SQL wrappers and C-unwind worker entrypoints |
| outbound_ffi | yes | PostgreSQL pg_sys calls and DSM/shm_mq |
| concurrency_async | yes | Tokio, shared-memory locks, worker channels |
| untrusted_deserialization | yes | JSON/NATS responses and postcard IPC |
| multi_tenant_authz | yes | SQL roles share configured broker credentials |
| unsafe_simd | no | no local SIMD implementation |
| network_protocol_parser | partial | protocol handling delegated to async-nats/reqwest |
| subprocess_exec | no | no runtime subprocess execution |
| crypto_secrets | yes | configured TLS certificate/private-key paths |
