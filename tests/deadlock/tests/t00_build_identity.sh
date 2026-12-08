#!/usr/bin/env bash
# t00_build_identity.sh — build-identity guard (preflight).
#
# Verifies the installed pgnats artifact was built from THIS worktree's source.
# shadow-rs stamps the build commit into pgnats_version().short_commit, so a
# stale pre-fix artifact reused from the shared CARGO_TARGET_DIR is detectable.
#
# This runs as a normal test (via run.sh's test loop, which sources lib.sh), so
# start_cluster/psql_q are in scope. It must appear first in the default TESTS.
#
#   PASS  short_commit matches HEAD (or EXPECT_COMMIT)
#   FAIL  mismatch — stale artifact (or a failed CREATE EXTENSION)
#   SKIP  git metadata unavailable and no EXPECT_COMMIT, or SKIP_INSTALL=1

set -uo pipefail
source "$(dirname "$0")/../lib.sh"
TEST_NAME="t00_build_identity"

REPO_ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"

# SKIP_INSTALL=1 means no install happened this run; nothing to verify.
if [ "${SKIP_INSTALL:-0}" = "1" ]; then
    finish SKIP "SKIP_INSTALL=1; build identity not verified"
fi

# Determine the expected commit.
expected=""
full=""
if [ -n "${EXPECT_COMMIT:-}" ]; then
    expected="$EXPECT_COMMIT"
else
    full="$(git -c "safe.directory=$REPO_ROOT" -C "$REPO_ROOT" rev-parse HEAD 2>/dev/null || true)"
    expected="$(git -c "safe.directory=$REPO_ROOT" -C "$REPO_ROOT" rev-parse --short HEAD 2>/dev/null || true)"
    if [ -z "$expected" ]; then
        finish SKIP "git metadata unavailable; cannot verify build identity (set EXPECT_COMMIT)"
    fi
fi
log "build-identity guard: expected short_commit=$expected"

start_cluster
trap 'stop_cluster' EXIT
if ! psql_run -c "CREATE EXTENSION pgnats;" >/dev/null 2>&1; then
    finish FAIL "CREATE EXTENSION failed during build-identity guard"
fi
built="$(psql_q -c "SELECT short_commit FROM pgnats_version();" 2>/dev/null | head -1)"

# Accept an exact match, or a prefix of the full HEAD (short-hash length drift).
ok=0
if [ -n "$built" ] && [ "$built" = "$expected" ]; then
    ok=1
elif [ -n "$built" ] && [ -n "$full" ] && [ "${full#"$built"}" != "$full" ]; then
    ok=1
fi

if [ "$ok" -eq 1 ]; then
    finish PASS "installed short_commit matches source ($built)"
else
    finish FAIL "build identity mismatch: built=${built:-<empty>} expected=$expected (stale CARGO_TARGET_DIR artifact?)"
fi
