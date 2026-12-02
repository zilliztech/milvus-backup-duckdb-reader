# Development Guide

This repository is based on [duckdb/extension-template-rs](https://github.com/duckdb/extension-template-rs). It is a pure-Rust extension built on DuckDB C Extension API v2 (`duckdb-neo` + `duckdb-loadable-macros`, targeting DuckDB **v2.0.1**; versions must match exactly), requiring neither a DuckDB source build nor C/C++ extension code. The `extension-ci-tools` CI/CD pipeline is preconfigured in `.github/workflows/`.

## Building from Source

Prerequisites: a Rust toolchain, Python 3 with `venv` support, Make, Git, and the DuckDB **v2.0.1** CLI to load the built extension. Download the matching CLI from the [DuckDB v2.0.1 release](https://github.com/duckdb/duckdb/releases/tag/v2.0.1) and place it on your `PATH` (or at `./build/duckdb`; the CLI is not produced by the extension build).

```shell
git clone --recurse-submodules https://github.com/zilliztech/milvus-backup-duckdb-reader.git
cd milvus-backup-duckdb-reader

# Creates a Python venv, installs the DuckDB v2.0.1 test client, detects the platform
DUCKDB_TEST_VERSION=v2.0.1 make configure

# Builds with cargo and appends extension metadata; artifacts land in build/debug
make debug        # or: make release
```

Load the build output from `build/debug/extension/milvus_backup/milvus_backup.duckdb_extension` using `duckdb -unsigned` and an absolute `LOAD` path (the file name is already correct).

## Testing

Tests use the SQLLogicTest format in [`test/sql/`](../test/sql) and run through the DuckDB Python client installed by `make configure` (pinned to v2.0.1):

```shell
make test_debug    # or: make test_release
```

## Debugging in VS Code

VS Code breakpoint debugging is preconfigured in `.vscode/`. Install the CodeLLDB extension and press **F5**:

- `"run version query"` loads the extension automatically and hits breakpoints.
- `"interactive"` runs SQL manually in the integrated terminal.

Both configurations use `./build/duckdb`.

**macOS notes:**

- The official `build/duckdb` binary uses Hardened Runtime, which prevents debugger attachment. Re-sign it ad hoc with `codesign --force --sign - ./build/duckdb` (repeat after re-downloading the CLI).
- If `LOAD` is killed by `SIGKILL` (exit 137) after `make debug`, remove the old extension artifacts before rebuilding. This works around signed-page poisoning caused by inode reuse.
- DuckDB internals ship without debug symbols, so only extension code can be debugged. If breakpoints jump across threads, run `SET threads TO 1`.

## Building for WebAssembly (WASM)

In addition to the native prerequisites, install and configure the Emscripten SDK (providing `emcc`) and add the Rust target:

```shell
rustup target add wasm32-unknown-emscripten
make wasm_eh
```

The output lands at `./build/wasm_eh/release/milvus_backup.duckdb_extension.wasm`, which DuckDB-Wasm can load in Node.js or a browser.

## Changing the DuckDB Target Version

`DUCKDB_TEST_VERSION` controls only the test client version; **it does not change the extension build target**. Use [`upgrade.sh`](../upgrade.sh) to update `duckdb-neo`, `duckdb-loadable-macros`, `Makefile`, the CI workflow, and the extension entry point together (both crates must correspond to the same DuckDB version).

The example below uses the crate versions for v2.0.1 — update the first three variables to target another release:

```shell
NEO_VERSION=0.20001.0
MACROS_VERSION=1.20001.0
DUCKDB_VERSION=v2.0.1

./upgrade.sh "$NEO_VERSION" "$MACROS_VERSION"
cargo update
make clean_all
DUCKDB_TEST_VERSION="$DUCKDB_VERSION" make configure
make debug
make test_debug
```

`make clean_all` removes the entire `build/` directory. If your DuckDB CLI lives at `build/duckdb`, download it again and repeat the ad-hoc `codesign` step before debugging on macOS.

## Contributing Conventions

- Follow the [Conventional Commits](../AGENTS.md) rules in `AGENTS.md`.
- Keep the **one-function-per-file** registration convention in `crates/core/src/`.
- Add or update SQLLogicTests in [`test/sql/`](../test/sql) and verify `make test_debug` passes before opening a PR.
