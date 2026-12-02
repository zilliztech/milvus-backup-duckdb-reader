# Architecture

`milvus-backup-duckdb-reader` reads Milvus backup directories directly through DuckDB's `FileSystem` API via a windowed `FileView` abstraction. This allows the same pure-Rust Parquet and Avro decoders to read local files, S3 range requests (via `httpfs`), and Parquet payloads embedded inside storage-v1 binlog envelopes without copying full files or linking C/C++ reader libraries.

## Data Flow

```mermaid
flowchart LR
    Storage["Local Disk / s3:// (httpfs)"] --> FS["DuckDB FileSystem (FileView)"]

    FS --> Meta["Meta JSON Reader (meta.rs)"]
    Meta --> F1["milvus_backups()"]
    Meta --> F2["milvus_backup_collections()"]

    FS --> Binlog["Binlog v1 & v2 Parquet (binlog.rs, parquet/)"]
    FS --> Snap["Snapshot Avro & Parquet (snapshot.rs, avro.rs)"]
    FS --> Tomb["Delta & L0 Tombstones (tombstone.rs)"]

    Binlog --> Scan["milvus_backup_scan() — Projection Pushdown & Early LIMIT"]
    Snap --> Scan
    Tomb --> Scan
    Scan --> Out["DuckDB Vector Chunks"]
```

## Workspace & Module Map

The Cargo workspace contains three crates, with dependency versions managed centrally in the root [`Cargo.toml`](Cargo.toml):

| Path | Responsibility |
| --- | --- |
| `crates/native` (`milvus_backup`) | Native `cdylib` and DuckDB C Extension API v2 entry point |
| `crates/wasm` (`milvus_backup_wasm`) | WebAssembly `staticlib` sharing the same entry point |
| `crates/core` (`milvus_backup_core`) | All extension logic (follows a **one-function-per-file** convention; `lib.rs` only declares modules and calls top-level `register`) |

### `crates/core/src/` Modules

| Module | Responsibility |
| --- | --- |
| `version.rs` | `milvus_backup_version()` scalar function |
| `backups.rs` | `milvus_backups(root_path)` backup inventory table function (meta JSON only) |
| `collections.rs` | `milvus_backup_collections(...)` collection/schema table function (meta JSON only) |
| `scan.rs` | `milvus_backup_scan(...)` table function with projection pushdown, segment batching, and early `LIMIT` |
| `meta.rs` | Shared meta JSON readers (`backup_meta.json`, `collection_meta.json`, `partition_meta.json`, `segment_meta.json`, and `full_meta.json` for collection-level L0 segments) |
| `paths.rs` | Reconstructing backup-relative binlog paths across writer generations (`group_id` layout differences and L0 partition `-1`) |
| `schema.rs` | Milvus collection schema parsing and Milvus → DuckDB type mapping |
| `binlog.rs` | Storage-v1 event envelope (`0xfffabc`) and storage-v2 bare Parquet dispatch |
| `parquet/` | Minimal in-house Parquet reader over `FileView` (PLAIN + dictionary, RLE/bit-packed levels, ZSTD/Snappy/uncompressed, 3-level `LIST`) |
| `snapshot.rs` | Milvus 3.0 snapshot bundle walker (`bundle/exports/<uuid>/...`) |
| `avro.rs` | Generic Avro Object Container File (OCF) decoder for snapshot and `milvus-storage` manifests |
| `tombstone.rs` | Segment-local delta log and collection-level L0 tombstone decoding across storage-v1/v2 formats |

## Key Invariants

- **Meta-only functions never open data files:** `milvus_backups` and `milvus_backup_collections` strictly read metadata JSON.
- **Unknown metadata returns `NULL`:** Missing counts or attributes (e.g., snapshot row counts or pre-collection-ID partition/segment entries) stay `NULL` rather than defaulting to `0` or `false`.
- **Milvus delete semantics:** An inserted row `(pk, insert_ts)` is suppressed if and only if a tombstone `(pk, delete_ts)` exists with `delete_ts > insert_ts`.
- **Single-version ABI pin:** The extension targets DuckDB's unstable C API v2 (`USE_UNSTABLE_C_API=1`, `CAPI_VERSION=2`), so compiled binaries load only in the exact matching DuckDB release.
