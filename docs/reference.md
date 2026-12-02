# Function Reference

All four functions are read-only. Metadata functions (`milvus_backups`, `milvus_backup_collections`) read only meta JSON and never touch binlogs; only `milvus_backup_scan` reads data files. Anything the metadata does not record returns `NULL`, never a fabricated zero.

| Function | Kind | Reads data files | Purpose |
| --- | --- | :---: | --- |
| [`milvus_backup_version()`](#milvus_backup_version) | Scalar | No | Return the loaded extension name and version |
| [`milvus_backups(root_path)`](#milvus_backupsroot_path) | Table | No | List all backups found under a root directory |
| [`milvus_backup_collections(root_path, backup_name)`](#milvus_backup_collectionsroot_path-backup_name) | Table | No | Inspect collections, schemas, and indexes in one backup |
| [`milvus_backup_scan(root_path, backup_name, collection)`](#milvus_backup_scanroot_path-backup_name-collection) | Table | Yes | Scan collection rows with optional tombstone filtering and system columns |

---

## `milvus_backup_version()`

Returns a single `VARCHAR` identifying the extension and version (e.g., `milvus_backup 0.1.1`).

---

## `milvus_backups(root_path)`

One row per backup found under `root_path` (a directory containing one or more backups). Unknown roots scan to zero rows, since the path is treated as a glob.

| Column | Type | Description |
| --- | --- | --- |
| `path` | `VARCHAR` | Backup directory as resolved under the root |
| `name` | `VARCHAR` | Backup name (directory name) |
| `id` | `VARCHAR` | Backup ID from `backup_meta.json` |
| `milvus_version` | `VARCHAR` | Milvus version the backup was taken with |
| `format` | `VARCHAR` | `binlog` or `snapshot` |
| `created_at` | `TIMESTAMPTZ` | Backup start time, with fallbacks for older writers |
| `backup_timestamp` | `UBIGINT` | Backup TSO (hybrid timestamp) |
| `size_bytes` | `BIGINT` | Total backup size recorded in meta |
| `databases` | `VARCHAR[]` | Databases covered, from `database_backups` when present |
| `collection_names` | `VARCHAR[]` | Qualified `db.collection` names |
| `collection_count` | `BIGINT` | Number of collections recorded in the backup |
| `partition_count` | `BIGINT` | Snapshot backups: `0` (no partition level) |
| `segment_count` | `BIGINT` | Snapshot backups: `0` (no segment level in meta) |
| `num_rows_inserted` | `BIGINT` | `NULL` when the meta does not record it (snapshots) |
| `has_delete_logs` | `BOOLEAN` | `NULL` when undeterminable; stub delta-log entries do not count |
| `has_rbac` | `BOOLEAN` | `NULL` when the backup carries no `rbac_meta` |

---

## `milvus_backup_collections(root_path, backup_name)`

One row per collection inside a single backup. Unlike `milvus_backups`, an unknown backup name raises an error because the backup directory is located directly.

A single-argument overload `milvus_backup_collections(path)` takes the backup directory itself and reads the backup name from its metadata.

| Column | Type | Description |
| --- | --- | --- |
| `backup_name` | `VARCHAR` | Backup name |
| `db_name` | `VARCHAR` | Database name |
| `collection_name` | `VARCHAR` | Collection name |
| `collection_id` | `BIGINT` | `NULL` in older backups that did not record it |
| `backup_timestamp` | `UBIGINT` | Backup TSO, falling back to the backup-level value |
| `backup_physical_timestamp` | `UBIGINT` | Unix seconds, where the writer recorded it |
| `shards_num` | `BIGINT` | Number of shards configured on the collection |
| `consistency_level` | `VARCHAR` | Proto enum rendered as a name, e.g. `Bounded` |
| `size_bytes` | `BIGINT` | Collection size recorded in meta |
| `partition_count` | `BIGINT` | `NULL` when entries cannot be attributed to this collection |
| `segment_count` | `BIGINT` | Same attribution rule |
| `num_rows_inserted` | `BIGINT` | Same attribution rule; `NULL` for snapshot backups |
| `has_delete_logs` | `BOOLEAN` | From delta logs and L0 segments attributed to the collection |
| `has_index` | `BOOLEAN` | Whether recorded index metadata exists for the collection |
| `aliases` | `VARCHAR[]` | Collection aliases |
| `partition_names` | `VARCHAR[]` | Partition names |
| `fields` | `STRUCT(name, field_id, data_type, is_primary_key, element_type, dim, auto_id, is_dynamic)[]` | Schema fields; `data_type` is the Milvus type name, `dim` set for vectors |
| `indexes` | `STRUCT(index_name, index_type, field_name)[]` | Recorded index metadata |

---

## `milvus_backup_scan(root_path, backup_name, collection)`

Reads the data files of one collection and returns one column per schema field, named by field name. A two-argument overload `milvus_backup_scan(path, collection)` takes the backup directory itself.

If `collection` is ambiguous across databases, qualify it as `db.collection`. Projection pushdown ensures only referenced columns are read, and `LIMIT` stops early.

### Named Parameters

| Parameter | Default | Description |
| --- | --- | --- |
| `apply_deletes` | `true` | Apply delta-log tombstones with Milvus semantics: a row is suppressed when a delete record for its primary key carries a strictly larger timestamp (`delete_ts > insert_ts`) |
| `include_system` | `false` | Prepend `__row_id` (field 0) and `__timestamp` (raw TSO, field 1), both `BIGINT` |

---

## Milvus-to-DuckDB Type Mapping

| Milvus type | DuckDB type |
| --- | --- |
| `Bool` | `BOOLEAN` |
| `Int8` / `Int16` / `Int32` / `Int64` | `TINYINT` / `SMALLINT` / `INTEGER` / `BIGINT` |
| `Float` / `Double` | `FLOAT` / `DOUBLE` |
| `String` / `VarChar` / `Text` / `JSON` | `VARCHAR` (cast with `::JSON` or query with `->>` when needed) |
| `FloatVector(dim)` | `FLOAT[dim]` fixed-size array |
| `SparseFloatVector` | `STRUCT(indices UINTEGER[], values FLOAT[])` |
| `Array` | `LIST(element_type)`; legacy protobuf-backed or vector elements degrade to `BLOB` |
| `BinaryVector`, `Float16Vector`, `BFloat16Vector`, `Int8Vector`, `Geometry` | `BLOB` (raw bytes, lossless: float16 is `2 * dim` little-endian bytes, binary vector is `(dim + 7) / 8` bytes) |

---

## Snapshot-Format Backups

Milvus 3.0 servers export backups as self-contained snapshot bundles instead of copied binlogs. All functions support them:

```sql
SELECT * FROM milvus_backup_collections('/mnt/backups', 'backup_20261101');
SELECT count(*) FROM milvus_backup_scan('/mnt/backups', 'backup_20261101', 'docs');
```

**Writer-side caveats:**

- **Parquet storage only:** Data files are the exact bytes written by Milvus, so scanning requires the upstream default `dataNode.storage.format = parquet`. Clusters configured with `vortex` cannot be scanned (the error names the column-group format). `TEXT` fields stored through `milvus-storage`'s LOB layer decode when inline and error on oversized external LOB references.
- **Meta-only counts stay `NULL`:** `milvus_backup_collections` reports bundle counts (partitions, segments) without reading per-segment manifests, so `num_rows_inserted` and `has_delete_logs` stay `NULL` — scan the collection for exact row counts.
