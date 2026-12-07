#!/usr/bin/env bash
# run.sh — orchestrator for the pgnats deadlock regression harness.
#
# Runs INSIDE the builder image (pgnats-builder:pg15pg17), with the target
# worktree bind-mounted at /work/pgnats and CARGO_TARGET_DIR=/build/target:
#
#   docker run --rm \
#     -v /home/ddorofeev/<worktree>:/work/pgnats \
#     -v /home/ddorofeev/pgnats-build/target:/build/target \
#     -e CARGO_TARGET_DIR=/build/target \
#     -e PGVER=17 \
#     pgnats-builder:pg15pg17 \
#     bash /work/pgnats/tests/deadlock/run.sh
#
# Env knobs:
#   PGVER            15 | 17                       (default 17)
#   SKIP_INSTALL     1 to skip `cargo pgrx install` (and the identity guard)
#   TESTS            glob(s) of tests/ scripts     (default: in-pilot set)
#   WATCHDOG_SECS    per-step watchdog seconds     (default 10)
#   PER_TEST_TIMEOUT outer watchdog per test       (default 120)
#   EXPECT_COMMIT    override the expected build short_commit (pre-fix baseline
#                    runs only; default = `git rev-parse --short HEAD`)
#
# Default TESTS is the in-pilot set (t01..t06, t09). t07 (callback flood,
# Phase 4) and t08 (request-timeout clamp, Phase 5) are out of scope for the
# pilot fix/launcher branch and remain HANG there; run them explicitly once
# those phases land:
#   TESTS='/work/pgnats/tests/deadlock/tests/t*.sh'
#
# The shared CARGO_TARGET_DIR is reused across worktrees; cargo's mtime-based
# freshness can otherwise reuse a stale (pre-fix) artifact. Two mitigations:
#   1. `cargo clean -p pgnats` forces the crate rebuild (deps stay cached).
#   2. a build-identity guard compares the installed `pgnats_version()`'s
#      short_commit to the worktree HEAD and fails loudly on mismatch.
#
# Each test gets a fresh disposable cluster; nats-server is shared across the
# run. A test that hangs is caught by the outer watchdog and reported as
# HARNESS_HANG.

set -uo pipefail
cd "$(dirname "$0")"
HARNESS_DIR="$(pwd)"
REPO_ROOT="$(cd "$HARNESS_DIR/../.." && pwd)"

source "$HARNESS_DIR/lib.sh"

PGVER="${PGVER:-17}"
SKIP_INSTALL="${SKIP_INSTALL:-0}"
TESTS="${TESTS:-$HARNESS_DIR/tests/t0[1-6]_*.sh $HARNESS_DIR/tests/t09_*.sh}"
WATCHDOG_SECS="${WATCHDOG_SECS:-10}"
PER_TEST_TIMEOUT="${PER_TEST_TIMEOUT:-120}"

# Defaults used by run.sh itself (each test re-sources lib.sh, which overrides
# them via the exported env below).
NATS_HOST="${NATS_HOST:-127.0.0.1}"
NATS_PORT="${NATS_PORT:-4222}"
PGPORT="${PGPORT:-55432}"

export PGVER WATCHDOG_SECS NATS_HOST NATS_PORT PGPORT

log() { printf '[run.sh] %s\n' "$*" >&2; }

# ---------------------------------------------------------------------------
# 1. Install the extension from the target worktree (once), forcing a rebuild.
# ---------------------------------------------------------------------------
if [ "$SKIP_INSTALL" != "1" ]; then
    log "cargo clean -p pgnats (force crate rebuild; deps stay cached)"
    ( cd "$REPO_ROOT" && cargo clean -p pgnats )
    log "installing pgnats for pg$PGVER (features pg$PGVER,kv,object_store,sub)"
    ( cd "$REPO_ROOT" && \
      cargo pgrx install \
          --pg-config "/usr/lib/postgresql/$PGVER/bin/pg_config" \
          --no-default-features \
          --features "pg$PGVER,kv,object_store,sub" \
          --cargo=--locked )
    rc=$?
    if [ $rc -ne 0 ]; then
        log "FATAL: cargo pgrx install failed (rc=$rc)"
        exit 2
    fi
else
    log "SKIP_INSTALL=1 — assuming extension is already installed for pg$PGVER"
fi

# ---------------------------------------------------------------------------
# 2. Build-identity guard: the installed artifact must be built from this
#    worktree's source. shadow-rs stamps the build commit into
#    pgnats_version().short_commit, so a stale pre-fix artifact is detectable.
# ---------------------------------------------------------------------------
check_build_identity() {
    local expected full built
    if [ -n "${EXPECT_COMMIT:-}" ]; then
        expected="$EXPECT_COMMIT"
    else
        full="$(git -C "$REPO_ROOT" rev-parse HEAD 2>/dev/null || true)"
        expected="$(git -C "$REPO_ROOT" rev-parse --short HEAD 2>/dev/null || true)"
        if [ -z "$expected" ]; then
            log "WARN: git metadata unavailable in the container (the bind-mount only"
            log "      exposes /work/pgnats, not the shared .git). Cannot verify build"
            log "      identity; skipping the guard. Set EXPECT_COMMIT or mount the"
            log "      .git directory to enable it."
            return 0
        fi
    fi
    log "build-identity guard: expected short_commit=$expected"

    start_cluster
    if ! psql_run -c "CREATE EXTENSION pgnats;" >/dev/null 2>&1; then
        log "FATAL: CREATE EXTENSION failed during build-identity guard"
        stop_cluster
        exit 2
    fi
    built="$(psql_q -c "SELECT short_commit FROM pgnats_version();" 2>/dev/null | head -1)"
    stop_cluster

    # Accept an exact match, or a prefix of the full HEAD (guards against
    # shadow-rs/git short-hash length differences).
    ok=0
    if [ -n "$built" ] && [ "$built" = "$expected" ]; then
        ok=1
    elif [ -n "$built" ] && [ -n "${full:-}" ] && [ "${full#"$built"}" != "$full" ]; then
        ok=1
    fi

    if [ "$ok" -eq 1 ]; then
        log "build-identity OK: installed short_commit=$built"
        return 0
    fi

    log "FATAL: installed pgnats artifact does not match the worktree source"
    log "  built short_commit = ${built:-<empty>}"
    log "  expected (HEAD)    = $expected"
    log "  Stale CARGO_TARGET_DIR artifact detected. Re-run with a clean target"
    log "  dir, or set EXPECT_COMMIT to override (pre-fix baseline runs only)."
    exit 2
}

check_build_identity

# ---------------------------------------------------------------------------
# 3. Boot a shared nats-server.
# ---------------------------------------------------------------------------
log "starting nats-server on $NATS_HOST:$NATS_PORT"
NATS_DIR="$(mktemp -d /tmp/pgnats-nats.XXXXXX)"
nats-server -p "$NATS_PORT" -sd "$NATS_DIR" >"$NATS_DIR/nats.log" 2>&1 &
NATS_PID=$!
for i in $(seq 1 50); do
    if (exec 3<>"/dev/tcp/$NATS_HOST/$NATS_PORT") 2>/dev/null; then
        exec 3>&- 3<&- 2>/dev/null || true
        break
    fi
    sleep 0.1
done

# ---------------------------------------------------------------------------
# 4. Run each test in a fresh cluster.
# ---------------------------------------------------------------------------
declare -a RESULTS
overall=0
shopt -s nullglob
test_scripts=($TESTS)
shopt -u nullglob

if [ ${#test_scripts[@]} -eq 0 ]; then
    log "no tests matched: $TESTS"
    exit 2
fi

for test in "${test_scripts[@]}"; do
    name="$(basename "$test" .sh)"
    log "=== running $name ==="
    out="$HARNESS_DIR/.${name}.out"
    ( timeout "$PER_TEST_TIMEOUT" bash "$test" ) > "$out" 2>&1
    rc=$?
    result_line="$(grep '^RESULT ' "$out" | tail -1)"
    if [ -z "$result_line" ]; then
        if [ "$rc" -eq 124 ]; then
            status="HARNESS_HANG"
        else
            status="ERROR(rc=$rc)"
        fi
        printf 'RESULT %s %s (no result emitted; see %s)\n' "$name" "$status" "$out"
        RESULTS+=("$name|$status")
        overall=1
    else
        echo "$result_line"
        RESULTS+=("${result_line#RESULT }")
        case "$result_line" in
            *" PASS "*) ;;
            *) overall=1 ;;
        esac
    fi
done

# ---------------------------------------------------------------------------
# 5. Summary
# ---------------------------------------------------------------------------
echo
echo "======================================================"
echo "summary"
echo "======================================================"
for r in "${RESULTS[@]}"; do
    echo "  $r"
done
echo "------------------------------------------------------"
if [ "$overall" -eq 0 ]; then
    echo "ALL TESTS PASS"
else
    echo "ONE OR MORE TESTS FAILED / HUNG"
fi

# teardown nats
kill "$NATS_PID" 2>/dev/null || true
rm -rf "$NATS_DIR" || true

exit "$overall"
