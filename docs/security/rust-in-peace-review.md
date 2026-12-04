# pgnats source security review

Review date: 2026-12-03. Baseline: PR #32, `eb2a09b` (subsequently released
as 2.0.0 with version metadata and an SQL upgrade script).

## Method and scope

Applied the [rust-in-peace](https://github.com/scadastrangelove/rust-in-peace/tree/8ab2c21482874e74999fd58ea88144da40e9bde8)
`threat-model`, `vuln-scan` and `triage` guidance, including the Rust review
categories and false-positive rules. The static review covered SQL permissions,
callback identity and execution, NATS data handling, and shared-memory lifetime
and bounds. Separate focused reviews were followed by independent authorization
triage and patch review. A patch-review finding about catalog resolution was
addressed before publication.

This was an adapted source-review workflow with local regression testing, not
a run of the autonomous Docker/Claude pipeline. Miri, sanitizers, cargo-fuzz,
OpenGrep, CodeQL and production deployments were not exercised. No claim of a
complete vulnerability inventory or crash-pipeline verification is made.

See [THREAT_MODEL.md](../../THREAT_MODEL.md) for assumptions, assets and remaining
deployment questions. The baseline permission paths also exist in v1.1.1;
they were not introduced by the pgrx upgrade.

## Dispositions and changes

| ID | Area | Disposition | Change |
|---|---|---|---|
| F-001 | Privileged callback management and identity | Confirmed by source review; covered by permission/identity regression tests | Require superuser for subscription changes; validate exact input signature and function/schema ownership; preserve identifier quoting and recheck before invocation |
| F-002 | FDW validator authorization | Confirmed by source review; direct-call denial regression test | Require superuser before emitting configuration messages |
| F-003 | Broker credential access | Confirmed by source review; grant, role-change, revocation and search-path regression tests | Check foreign-server USAGE on every SQL data operation against the same server OID whose options are read; use qualified catalog relations; deny unprivileged localhost fallback |
| F-004 | Ring queue boundary handling | Confirmed from the queue invariant; regression covers every offset | Read full records using wrapped-buffer logic and reject capacities smaller than a header |
| F-005 | Object metadata allocation | Confirmed eager-allocation pattern; adversarial broker behavior not dynamically verified | Remove metadata-sized preallocation; ordinary object reads remain covered by integration tests |
| F-006 | Connection cache invalidation | Confirmed reload contract defect; no claim of demonstrated cross-broker data disclosure | Clear object-store handles alongside KV and JetStream handles; exercise an object read after forced reload |

Callback identifier confusion was merged into F-001, since it must be addressed
by the same execution-identity fix. The authenticated-input findings are ranked
MEDIUM under the skill's precondition-based rubric; this does not diminish the
potential impact of privileged execution. F-006 is LOW as a cache-contract
finding whose broader security impact has not been established. No CVSS scores
or new advisory identifiers are assigned.

Parameterized message values and callback payloads were not classified as SQL
injection. Configuration-only TLS fallback behavior and future misuse of the
DSM wrappers remain hardening leads, without a demonstrated attacker-controlled
path in this review. General traffic-volume exhaustion was not counted as a
separate finding. Removing eager allocation does not impose a new arbitrary
limit on object size or make unbounded object reads safe against all resource
exhaustion.

## Operational changes

- Subscription registration/removal and FDW configuration require a PostgreSQL
  superuser. Function EXECUTE grants cannot bypass this runtime requirement.
- Callbacks must have one `bytea` input and be owned by a superuser in a
  superuser-controlled schema. The standard `public` schema owned by
  `pg_database_owner` is accepted when the database owner is a superuser.
  Existing callbacks that no longer meet these conditions are rejected at
  execution. Review existing subscription rows before deployment.
- Ordinary SQL roles need both function EXECUTE and USAGE on the configured
  foreign server. For example, an administrator can grant:

  ```sql
  GRANT USAGE ON FOREIGN SERVER nats_fdw_server TO application_role;
  ```

  These roles share the configured NATS identity; broker-side subject
  permissions still determine its reach. Without a configured server, the
  localhost fallback is reserved for superusers.
- Configuration changes invalidate all cached broker handles. Permission checks
  are repeated after role changes and grants/revocations.
- No SQL function signatures or extension catalog objects change. Install the
  rebuilt library and restart PostgreSQL, including preloaded background workers.

## Validation and limits

Local macOS / PostgreSQL 15 validation passed: **37 tests** (11 ring-buffer
tests and 26 PostgreSQL/NATS integration tests), Clippy with warnings denied
and all extension features enabled, formatting, JSON and diff checks. These
checks ran on the security changes over PR #32; rebasing onto the 2.0.0 release
adds only the already-validated release metadata and SQL upgrade script.

The regression suite covers administrative denial, allowed data access,
revocation after connection caching, hostile search paths, callback quoting,
owner changes and namespace ownership, queue wrap positions, and cache reloads.
The existing background-worker and NATS tests remain part of validation.

Dependency fixes belong to PR #32 / release 2.0.0. Its raw RustSec audit still
reports the explicitly mitigated `curve25519-dalek` advisory and two maintenance
notices; this source review does not suppress them. Linux CI and Postgres Pro
runtime behavior remain outside the local validation evidence.
