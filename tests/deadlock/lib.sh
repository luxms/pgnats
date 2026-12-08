#!/usr/bin/env bash
# lib.sh — shared helpers for the pgnats deadlock regression harness.
#
# This harness is a black-box driver: it never links against the extension.
# It installs the extension from the bind-mounted worktree, boots a disposable
# PostgreSQL cluster with `shared_preload_libraries='pgnats'` and a local
# nats-server, and drives the SQL API from psql connections while polling
# pg_stat_activity wait events and guarding every blocking step with an
# external watchdog (`timeout`).
#
# Contract (do not weaken without recording the reason):
#   - synchronization is a pg_advisory_lock barrier, never pg_sleep;
#   - assertions observe completion / wait events, never `is_ok() || is_err()`;
#   - every blocking step runs under `timeout`.

set -uo pipefail

# ---------------------------------------------------------------------------
# Environment / configuration
# ---------------------------------------------------------------------------
PGVER="${PGVER:-17}"
PGROOT="/usr/lib/postgresql/${PGVER}"
export PATH="${PGROOT}/bin:${PATH}"

NATS_HOST="${NATS_HOST:-127.0.0.1}"
NATS_PORT="${NATS_PORT:-4222}"
PGPORT="${PGPORT:-55432}"

# Advisory lock key used as the deterministic barrier between the driver and
# a callback running in the background worker. Cluster-scoped, session-level.
BARRIER_KEY="${BARRIER_KEY:-4242}"

# How long a blocking step may run before the watchdog declares a hang.
WATCHDOG_SECS="${WATCHDOG_SECS:-10}"

# ---------------------------------------------------------------------------
# State (set by start_cluster / start_nats)
# ---------------------------------------------------------------------------
DATADIR=""
SOCKDIR=""
NATS_DIR=""
NATS_PID=""

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
log() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*" >&2; }
die() { printf 'ERROR: %s\n' "$*" >&2; exit 2; }

# ---------------------------------------------------------------------------
# Cluster lifecycle
# ---------------------------------------------------------------------------
as_postgres() { runuser -u postgres -- "$@"; }

start_cluster() {
    DATADIR="$(mktemp -d "${TMPDIR:-/tmp}/pgnats-pg.XXXXXX")"
    SOCKDIR="$(mktemp -d "${TMPDIR:-/tmp}/pgnats-sock.XXXXXX")"
    chown postgres:postgres "$DATADIR" "$SOCKDIR"

    as_postgres initdb -D "$DATADIR" -U postgres --auth=trust >/dev/null 2>&1 \
        || die "initdb failed; see $DATADIR"

    cat >> "$DATADIR/postgresql.conf" <<CONF
shared_preload_libraries = 'pgnats'
max_worker_processes = 32
listen_addresses = '$NATS_HOST'
unix_socket_directories = '$SOCKDIR'
port = $PGPORT
CONF

    as_postgres pg_ctl -D "$DATADIR" -l "$DATADIR/pg.log" -w start >/dev/null 2>&1 \
        || die "pg_ctl start failed; see $DATADIR/pg.log"
}

stop_cluster() {
    if [ -n "$DATADIR" ]; then
        as_postgres pg_ctl -D "$DATADIR" -m immediate -w stop >/dev/null 2>&1 || true
        rm -rf "$DATADIR" "$SOCKDIR" || true
        DATADIR=""; SOCKDIR=""
    fi
}

# ---------------------------------------------------------------------------
# NATS lifecycle
# ---------------------------------------------------------------------------
start_nats() {
    NATS_DIR="$(mktemp -d "${TMPDIR:-/tmp}/pgnats-nats.XXXXXX")"
    nats-server -p "$NATS_PORT" -sd "$NATS_DIR" >"$NATS_DIR/nats.log" 2>&1 &
    NATS_PID=$!
    local i
    for i in $(seq 1 50); do
        if (exec 3<>"/dev/tcp/$NATS_HOST/$NATS_PORT") 2>/dev/null; then
            exec 3>&- 3<&- 2>/dev/null || true
            return 0
        fi
        sleep 0.1
    done
    die "nats-server did not come up on $NATS_HOST:$NATS_PORT (see $NATS_DIR/nats.log)"
}

stop_nats() {
    if [ -n "${NATS_PID:-}" ]; then kill "$NATS_PID" 2>/dev/null || true; NATS_PID=""; fi
    if [ -n "${NATS_DIR:-}" ]; then rm -rf "$NATS_DIR" || true; NATS_DIR=""; fi
}

# ---------------------------------------------------------------------------
# psql helpers
# ---------------------------------------------------------------------------
psql_run() { psql -h "$SOCKDIR" -p "$PGPORT" -U postgres -d postgres -v ON_ERROR_STOP=1 "$@"; }
psql_q()   { psql -h "$SOCKDIR" -p "$PGPORT" -U postgres -d postgres -Atq "$@"; }

# Run psql against an arbitrary database name.
psql_db_q() {
    local db="$1"; shift
    psql -h "$SOCKDIR" -p "$PGPORT" -U postgres -d "$db" -Atq "$@"
}

# ---------------------------------------------------------------------------
# Committed setup shared by every test. Run once per fresh cluster.
# ---------------------------------------------------------------------------
setup_extension() {
    psql_run -c "CREATE EXTENSION pgnats;" >/dev/null \
        || die "CREATE EXTENSION pgnats failed"
    # The FDW validator sends NewConfig to the launcher, which starts the
    # subscriber worker for this database.
    psql_run -c "CREATE SERVER nats_srv FOREIGN DATA WRAPPER pgnats_fdw OPTIONS (host '$NATS_HOST', port '$NATS_PORT');" >/dev/null \
        || die "CREATE SERVER failed"
    psql_run -c "CREATE TABLE IF NOT EXISTS public.release_flags (id int PRIMARY KEY);" >/dev/null
}

# ---------------------------------------------------------------------------
# Wait-event polling (the observable completion signal)
# ---------------------------------------------------------------------------

# Poll until at least one backend matching `pattern` reports `wait_event`.
# Args: <backend_type LIKE pattern> <wait_event> [timeout_seconds]
# Returns 0 on success, 1 on timeout.
wait_for_wait_event() {
    local pattern="$1" wait_event="$2" timeout_s="${3:-15}"
    local deadline=$(( $(date +%s) + timeout_s ))
    local got
    while [ "$(date +%s)" -lt "$deadline" ]; do
        got="$(psql_q -c "SELECT count(*) FROM pg_stat_activity WHERE backend_type LIKE '$pattern' AND wait_event = '$wait_event'" 2>/dev/null)"
        if [ "${got:-0}" -gt 0 ]; then
            return 0
        fi
        sleep 0.2
    done
    return 1
}

# Poll until at least one backend matches `pattern` (LIKE). Returns 0 on
# success, 1 on timeout.
wait_for_backend() {
    local pattern="$1" timeout_s="${2:-15}"
    local deadline=$(( $(date +%s) + timeout_s ))
    local got
    while [ "$(date +%s)" -lt "$deadline" ]; do
        got="$(psql_q -c "SELECT count(*) FROM pg_stat_activity WHERE backend_type LIKE '$pattern'" 2>/dev/null)"
        if [ "${got:-0}" -gt 0 ]; then
            return 0
        fi
        sleep 0.2
    done
    return 1
}

# Wait until a subject appears in pgnats.subscriptions (i.e. the worker has
# processed the subscribe and begun installing the NATS subscription), then
# give the NATS subscription task a beat to register with the server so a
# subsequent publish is not lost. Returns 0 on success, 1 on timeout.
wait_for_subscription() {
    local subject="$1" timeout_s="${2:-15}"
    local deadline=$(( $(date +%s) + timeout_s ))
    local got
    while [ "$(date +%s)" -lt "$deadline" ]; do
        got="$(psql_q -c "SELECT count(*) FROM pgnats.subscriptions WHERE subject = '$subject';" 2>/dev/null)"
        if [ "${got:-0}" -gt 0 ]; then
            sleep 1
            return 0
        fi
        sleep 0.3
    done
    return 1
}

# Publish `payload` to `subject` until the worker blocks on the advisory-lock
# barrier (wait_event='advisory'), retrying to absorb a lost publish (issued
# before the NATS subscription was live). Returns 0 on success, 1 on timeout.
trigger_callback_blocking() {
    local subject="$1" timeout_s="${2:-25}"
    local deadline=$(( $(date +%s) + timeout_s ))
    while [ "$(date +%s)" -lt "$deadline" ]; do
        psql_run -c "SELECT nats_publish_text('$subject', 'go');" >/dev/null 2>&1 || true
        if wait_for_wait_event 'pgnats_bgw_subscriber%' 'advisory' 2; then
            return 0
        fi
    done
    return 1
}

# Observe a wait event as a diagnostic, never failing. The pre-fix launcher
# flush-waits (MessageQueueSend) and the pre-fix worker blocks on the bus lock
# (pgnats_launcher_message_bus); the fixed code does neither, so their absence
# is the expected "fixed" signal, not a test failure.
observe_wait_event() {
    local pattern="$1" wait_event="$2" timeout_s="${3:-5}"
    if wait_for_wait_event "$pattern" "$wait_event" "$timeout_s"; then
        log "observed $wait_event on '$pattern' (pre-fix marker)"
    else
        log "did NOT observe $wait_event on '$pattern' (fixed: nonblocking path)"
    fi
}

# Dump a compact wait-event line for every pgnats backend, for diagnostics.
dump_wait_events() {
    psql_q -c "SELECT backend_type || '|' || COALESCE(wait_event_type,'-') || '|' || COALESCE(wait_event,'-') || '|' || COALESCE(state,'-') FROM pg_stat_activity WHERE backend_type LIKE 'pgnats%' ORDER BY backend_type" 2>/dev/null || true
}

# ---------------------------------------------------------------------------
# Deterministic advisory-lock barrier
# ---------------------------------------------------------------------------

# Start a background psql that holds the barrier lock and releases it when a
# row is inserted into public.release_flags. Returns the locker PID in $1.
start_barrier_locker() {
    local outvar="$1"
    local locker_sql
    locker_sql="$(mktemp)"
    cat > "$locker_sql" <<SQL
\set ON_ERROR_STOP on
SELECT pg_advisory_lock($BARRIER_KEY);
DO \$\$
DECLARE i int := 0;
BEGIN
  WHILE NOT EXISTS (SELECT 1 FROM public.release_flags WHERE id = 1) LOOP
    PERFORM pg_sleep(0.1);
    i := i + 1;
    IF i > 6000 THEN RAISE EXCEPTION 'release never signaled'; END IF;
  END LOOP;
END
\$\$;
SELECT pg_advisory_unlock($BARRIER_KEY);
SQL
    # NOTE: do not unlink the file here — psql opens it asynchronously and
    # racing the open with an rm would make the locker exit without holding
    # the barrier. The file lives in /tmp and is reclaimed with the container.
    psql_run -f "$locker_sql" >/dev/null 2>&1 &
    printf -v "$outvar" '%s' "$!"
}

# Release the barrier: commit a row the locker is polling for.
release_barrier() {
    psql_run -c "INSERT INTO public.release_flags VALUES (1) ON CONFLICT (id) DO NOTHING;" >/dev/null
}

# ---------------------------------------------------------------------------
# Watchdog
# ---------------------------------------------------------------------------

# Run one SQL statement under `timeout` against a named database; echo the
# exit code on the last line (124 == timed out). The query's own stdout is
# discarded by the caller (rc="${rc##*$'\n'}").
psql_watch() {
    local secs="$1" db="$2" sql="$3"
    timeout "$secs" psql -h "$SOCKDIR" -p "$PGPORT" -U postgres -d "$db" \
        -v ON_ERROR_STOP=1 -c "$sql" 2>/dev/null
    echo "$?"
}

# ---------------------------------------------------------------------------
# Result reporting
# ---------------------------------------------------------------------------

# finish <status> <message>
#   status: PASS | HANG | BOUNDED_ERROR | FAIL | SKIP | ERROR
# Always exits 0 so run.sh can aggregate; the status is what gets reported.
finish() {
    local status="$1"; shift
    printf 'RESULT %s %s %s\n' "${TEST_NAME:-?}" "$status" "$*"
    exit 0
}
