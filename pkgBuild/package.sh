#!/usr/bin/env bash
# Build against one installed server's headers without sharing vendor bindings.
set -euo pipefail

if [[ $# != 4 ]]; then
    echo "Usage: $0 PACKAGE_ID PG_MAJOR PG_CONFIG OUT_DIR" >&2
    exit 2
fi
package_id=$1
pg_major=$2
pg_config=$3
out_dir=$4
case "$package_id" in
    ''|*[!a-zA-Z0-9_-]*) echo "Invalid package ID: $package_id" >&2; exit 2 ;;
esac
case "$pg_major" in
    15|16|17|18) ;;
    *) echo "Unsupported PostgreSQL major: $pg_major" >&2; exit 2 ;;
esac

includedir_server=$("$pg_config" --includedir-server)
includedir=$("$pg_config" --includedir)
probe_dir=$(mktemp -d)
trap 'rm -rf "$probe_dir"' EXIT

# #34: vendor names do not reliably identify the TransactionId ABI. Compile
# against the exact selected headers; do not infer it from a previous build.
probe_xid_width() {
    "${CC:-clang}" -std=gnu11 -fsyntax-only -x c \
        -I"$includedir_server" -I"$includedir" - >"$probe_dir/compiler.log" 2>&1 <<EOF
#include "postgres.h"
_Static_assert(sizeof(TransactionId) == $1, "TransactionId width mismatch");
EOF
}
if probe_xid_width 4; then
    xid_bits=32
elif probe_xid_width 8; then
    xid_bits=64
else
    echo "Cannot determine a supported TransactionId width from $pg_config" >&2
    cat "$probe_dir/compiler.log" >&2
    exit 1
fi

features="pg${pg_major},kv,object_store,sub"
if [[ $xid_bits == 64 ]]; then
    features+=",xid8"
fi

export CARGO_TARGET_DIR="$PWD/target/package/${package_id}-pg${pg_major}-xid${xid_bits}"
export PGRX_HOME="$CARGO_TARGET_DIR/pgrx"
export PGRX_PG_CONFIG_PATH="$pg_config"
mkdir -p "$PGRX_HOME"
echo "Packaging $package_id: pg$pg_major, TransactionId=$xid_bits bits, features=$features"

# Vendor version strings can differ from upstream PostgreSQL's version string.
# pgrx still checks the selected headers, including its XID width assertions.
cargo pgrx init "--pg${pg_major}" "$pg_config" --skip-version-check
cargo pgrx package --pg-config "$pg_config" --no-default-features \
    --features "$features" --cargo=--locked --out-dir "$out_dir"
