#!/usr/bin/env bash
# Install the compiler and cargo-pgrx used by this checkout in CI images.
set -euo pipefail

rust_version=$(sed -n 's/^rust-version = "\([^"]*\)"/\1/p' Cargo.toml)
pgrx_version=$(cat .cargo-pgrx-version)
pgrx_revision=$(sed -n 's|^source = "git+https://github.com/luxms/pgrx[^"#]*#\([a-f0-9]*\)"$|\1|p' Cargo.lock | head -n 1)
test -n "$rust_version"
test -n "$pgrx_revision"

archive="rust-${rust_version}-x86_64-unknown-linux-gnu"
work_dir=$(mktemp -d)
trap 'rm -rf "$work_dir"' EXIT
curl --fail --show-error --location "https://static.rust-lang.org/dist/${archive}.tar.xz" -o "$work_dir/${archive}.tar.xz"
curl --fail --show-error --location "https://static.rust-lang.org/dist/${archive}.tar.xz.sha256" -o "$work_dir/${archive}.tar.xz.sha256"
(
    cd "$work_dir"
    sha256sum --check "${archive}.tar.xz.sha256"
    tar -xJf "${archive}.tar.xz"
    "./${archive}/install.sh" --prefix=/usr/local
)

# Prefer these tools over older distribution packages, including under rpmbuild.
export PATH="/usr/local/bin:$PATH"
cargo install cargo-pgrx --git https://github.com/luxms/pgrx \
    --rev "$pgrx_revision" --version "$pgrx_version" --locked --root /usr/local --force
rustc --version
cargo pgrx --version
