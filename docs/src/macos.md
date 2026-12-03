# MacOS

Select the macOS SDK before building the PostgreSQL bindings:

```sh
export SDKROOT="$(xcrun --sdk macosx --show-sdk-path)"
cargo pgrx init --pg15 download
```

If you want to specify a custom PostgreSQL version or path to `pg_config`:

```sh
cargo pgrx init -pg<POSTGRES_VERSION> <path to pg_config>
```
