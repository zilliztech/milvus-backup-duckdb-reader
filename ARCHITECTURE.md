# Architecture

`milvus-backup-duckdb-reader` reads Milvus backup directories directly through DuckDB's `FileSystem` API via a windowed `FileView` abstraction. This allows the same pure-Rust Parquet and Avro decoders to read local files, S3 range requests (via `httpfs`), and Parquet payloads embedded inside storage-v1 binlog envelopes without copying full files or linking C/C++ reader libraries.

## Data Flow

```mermaid
flowchart LR
    Storage["Local Disk / s3:// (httpfs)"] --> FS["DuckDB FileSystem (FileView)"]

    FS --> Meta["Meta JSON Reader (backup/meta.rs)"]
    Meta --> F1["milvus_backups()"]
    Meta --> F2["milvus_backup_collections()"]

    FS --> Binlog["Binlog v1 & v2 Parquet (format/binlog.rs, format/parquet/)"]
    FS --> Snap["Snapshot Avro & Parquet (backup/snapshot.rs, format/avro.rs)"]
    FS --> Tomb["Delta & L0 Tombstones (format/tombstone.rs)"]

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
| `crates/core` (`milvus_backup_core`) | All extension logic (`lib.rs` delegates to `functions::register`; SQL entry points follow a **one-function-per-module** convention under `functions/`) |

### `crates/core/src/` Modules

Modules are organized into subdirectories matching a strict bottom-up DAG (L0 → L3) with no upward or cyclic dependencies:

| Layer | Module | Responsibility |
| --- | --- | --- |
| **L3** | `functions/mod.rs` | Top-level DuckDB function registration (`functions::register`) |
| **L3** | `functions/version.rs` | `milvus_backup_version()` scalar function |
| **L3** | `functions/backups.rs` | `milvus_backups(root_path)` backup inventory table function (meta JSON only) |
| **L3** | `functions/collections.rs` | `milvus_backup_collections(...)` collection/schema table function (meta JSON only) |
| **L3** | `functions/scan/` (`mod.rs`, `cursor.rs`, `decode.rs`, `sink.rs`) | `milvus_backup_scan(...)` table function: DuckDB lifecycle & registration (`mod`), per-segment lockstep cursor & tombstone filtering (`cursor`), logical Parquet/LIST/LOB/sparse batch decoding (`decode`), and pure `DataChunk` vector writing (`sink`) |
| **L3** | `functions/output.rs` | Shared DuckDB bind-argument helpers and `DataChunk` vector helpers used across table functions |
| **L2** | `backup/segment.rs` | Single-pass segment insert-file opening and 4-tier `field_id` attribution (`ResolvedSegment`) |
| **L2** | `backup/meta.rs` | Shared meta JSON models/readers (`backup_meta.json`, `collection_meta.json`, `partition_meta.json`, `segment_meta.json`, `full_meta.json`), unified backup/collection stats, and unified `CollectionData` discovery |
| **L2** | `backup/snapshot.rs` | Milvus 3.0 snapshot bundle walker (`bundle/exports/<uuid>/...`); depends only on `io` and `format/avro` |
| **L2** | `backup/paths.rs` | Reconstructing backup-relative binlog paths across writer generations (`group_id` layout differences and L0 partition `-1`) |
| **L2** | `backup/schema.rs` | Milvus collection schema parsing and Milvus → DuckDB type mapping (`TargetKind`) |
| **L1** | `format/binlog.rs` | Storage-v1 event envelope (`0xfffabc`) and storage-v2 bare Parquet dispatch |
| **L1** | `format/parquet/` | Minimal in-house Parquet reader over `FileView` (PLAIN + dictionary, RLE/bit-packed levels, ZSTD/Snappy/uncompressed, 3-level `LIST`) |
| **L1** | `format/avro.rs` | Generic Avro Object Container File (OCF) and raw binary decoder for snapshot and `milvus-storage` manifests |
| **L1** | `format/tombstone.rs` | Segment-local delta log and collection-level L0 tombstone decoding across storage-v1/v2 formats |
| **L0** | `io.rs` | Base I/O primitives (`BlockSource`, `FileView`, `FileSystem` read/JSON helpers, and candidate path probing) |

## Key Invariants

- **Meta-only functions never open data files:** `milvus_backups` and `milvus_backup_collections` strictly read metadata JSON.
- **Unknown metadata returns `NULL`:** Missing counts or attributes (e.g., snapshot row counts or pre-collection-ID partition/segment entries) stay `NULL` rather than defaulting to `0` or `false`.
- **Milvus delete semantics:** An inserted row `(pk, insert_ts)` is suppressed if and only if a tombstone `(pk, delete_ts)` exists with `delete_ts > insert_ts`.
- **Single-version ABI pin:** The extension targets DuckDB's unstable C API v2 (`USE_UNSTABLE_C_API=1`, `CAPI_VERSION=2`), so compiled binaries load only in the exact matching DuckDB release.
