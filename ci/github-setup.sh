#!/usr/bin/env bash
# Dependencies for disposable Ubuntu GitHub-hosted runners only.
set -euo pipefail

case "${PGVER:?PGVER must select a supported PostgreSQL major}" in
    15|16|17|18) ;;
    *) echo "Unsupported PostgreSQL major: $PGVER" >&2; exit 2 ;;
esac

sudo install -d /usr/share/postgresql-common/pgdg
curl --fail --show-error --silent --location \
    https://www.postgresql.org/media/keys/ACCC4CF8.asc \
    | sudo tee /usr/share/postgresql-common/pgdg/apt.postgresql.org.asc >/dev/null
echo 'deb [signed-by=/usr/share/postgresql-common/pgdg/apt.postgresql.org.asc] https://apt.postgresql.org/pub/repos/apt noble-pgdg main' \
    | sudo tee /etc/apt/sources.list.d/pgdg.list >/dev/null
sudo apt-get update -qq
sudo apt-get install -y --no-install-recommends \
    "postgresql-$PGVER" "postgresql-server-dev-$PGVER" \
    build-essential clang libclang-dev libssl-dev pkg-config \
    bison flex libreadline-dev zlib1g-dev libicu-dev python3

# cargo-pgrx installs its test library and generated SQL as the runner user.
# These are package directories on a disposable runner, not a deployed server.
sudo chown -R "$(id -u):$(id -g)" \
    "/usr/lib/postgresql/$PGVER/lib" "/usr/share/postgresql/$PGVER/extension"

nats_version=2.15.4
archive="nats-server-v${nats_version}-linux-amd64.tar.gz"
download_dir=$(mktemp -d)
trap 'rm -rf "$download_dir"' EXIT
curl --fail --show-error --silent --location \
    "https://github.com/nats-io/nats-server/releases/download/v${nats_version}/$archive" \
    -o "$download_dir/$archive"
curl --fail --show-error --silent --location \
    "https://github.com/nats-io/nats-server/releases/download/v${nats_version}/SHA256SUMS" \
    -o "$download_dir/SHA256SUMS"
(
    cd "$download_dir"
    grep "  $archive\$" SHA256SUMS | sha256sum --check --strict
    tar -xzf "$archive"
)
mkdir -p "$HOME/.local/bin"
install -m 755 "$download_dir/nats-server-v${nats_version}-linux-amd64/nats-server" \
    "$HOME/.local/bin/nats-server"
echo "$HOME/.local/bin" >> "${GITHUB_PATH:?GitHub runner required}"
"$HOME/.local/bin/nats-server" --version
