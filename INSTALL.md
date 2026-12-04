# Installation

> [!WARNING]
> To use the `subscribe` and `unsubscribe` functions, you must add the following to `postgresql.conf`:
> ```sh
> shared_preload_libraries = 'pgnats.so'
> ```

Requires PostgreSQL 15–18 and the Luxms fork of pgrx 0.20.1. Use a matching
`cargo-pgrx` version when building. PostgreSQL 14 and older are not supported.

## Prerequisite

1. Install [rust](https://www.rust-lang.org/tools/install) >= 1.99.1
2. Install prerequisites for [pgrx](https://github.com/pgcentralfoundation/pgrx?tab=readme-ov-file#system-requirements)

## Linux

### ALT Linux

```sh
# 1. Install cargo-pgrx
cargo install cargo-pgrx --git https://github.com/luxms/pgrx --rev 1ca798b43804189911fb2ac9b2d7a00151451a84 --version 0.20.1 --locked

# 2. Initialize pgrx
cargo pgrx init

# 3. Clone this repo
```

> [!WARNING]
> If you want to specify the path to the installed `pg_config`, use the following command:
>
> `cargo pgrx init --pg<POSTGRES_VERSION> <path to pg_config> --skip-version-check`


### Other Linux

#### Postgres Official

```sh
# 1. Install cargo-pgrx
cargo install cargo-pgrx --git https://github.com/luxms/pgrx --rev 1ca798b43804189911fb2ac9b2d7a00151451a84 --version 0.20.1 --locked

# 2. Initialize pgrx
cargo pgrx init [-pg<POSTGRES_VERSION> <path to pg_config>]

# 3. Clone this repo
```

#### PostgresPro Std. / Ent.

Use `xid8` only when the selected server headers define a 64-bit
`TransactionId`. Postgres Pro Standard uses 32-bit transaction IDs and must
be built without `xid8`. Keep pgrx's ABI assertions enabled.

After installing the matching cargo-pgrx and cloning this repository, the
packaging helper selects the feature from the installed headers:

```sh
bash pkgBuild/package.sh pgpro-std 15 /opt/pgpro/std-15/bin/pg_config target/packages/pgpro-std-pg15
bash pkgBuild/package.sh pgpro-ent 15 /opt/pgpro/ent-15/bin/pg_config target/packages/pgpro-ent-pg15
```

The helper requires Bash and Clang (or a compiler executable supplied in
`CC`). It separates Cargo output and PGRX configuration by package ID,
PostgreSQL major version, and transaction ID width. Astra, RPM, and ALT
packaging all use it, including for Jatoba and Tantor installations.

```sh
# 1. Install cargo-pgrx
cargo install cargo-pgrx --git https://github.com/luxms/pgrx --rev 1ca798b43804189911fb2ac9b2d7a00151451a84 --version 0.20.1 --locked

# 2. Clone this repo, then use pkgBuild/package.sh as shown above.
```

## Windows

```sh
# 1. Install cargo-pgrx
cargo install cargo-pgrx --git https://github.com/luxms/pgrx --rev 1ca798b43804189911fb2ac9b2d7a00151451a84 --version 0.20.1 --locked

# 2. Initialize pgrx
cargo pgrx init [-pg<POSTGRES_VERSION> <path to pg_config>]

# 3. Clone this repo
```
