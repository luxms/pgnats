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

> [!WARNING]
> You need to use feature `xid8` to build the extension:
>
> `cargo pgrx package --pg-config <path to pg_config> --features xid8`

```sh
# 1. Install cargo-pgrx
cargo install cargo-pgrx --git https://github.com/luxms/pgrx --rev 1ca798b43804189911fb2ac9b2d7a00151451a84 --version 0.20.1 --locked

# 2. Initialize pgrx
cargo pgrx init --pg<POSTGRES_VERSION> <path to pg_config>

# 3. Clone this repo
```

## Windows

```sh
# 1. Install cargo-pgrx
cargo install cargo-pgrx --git https://github.com/luxms/pgrx --rev 1ca798b43804189911fb2ac9b2d7a00151451a84 --version 0.20.1 --locked

# 2. Initialize pgrx
cargo pgrx init [-pg<POSTGRES_VERSION> <path to pg_config>]

# 3. Clone this repo
```
