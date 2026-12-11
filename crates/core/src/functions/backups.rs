//! `milvus_backups(root_path)` — one row per backup under a backup root.
//!
//! Reads only metadata JSON (`meta/*.json` plus per-collection bundle metadata
//! JSON for snapshot backups), never binlogs or Avro manifests. All reads go
//! through DuckDB's `FileSystem`, so `s3://` roots work wherever `httpfs` is
//! loaded.
//!
//! Lifecycle alignment:
//! * `bind`: validates `root_path` and declares the static output schema with
//!   zero I/O (`EXPLAIN` / `DESCRIBE` never glob local disk or S3).
//! * `init_global_state`: globs and sorts backup directories under `root_path`.
//! * `exec` + `partition_data`: workers claim one backup at a time in parallel
//!   and report its sorted index as the batch index so insertion-order
//!   preservation yields rows sorted by backup path without serializing I/O.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};

use duckdb_neo::{
    DuckDBType, Error, Result,
    bind_arguments::BindArguments,
    connection::Context,
    data_chunk::DataChunk,
    extension::Extension,
    file::FileSystem,
    signature::{FunctionDocumentationBuilder, FunctionParameter, SignatureBuilder},
    table_function::{
        BindFunctionHandle, ExecColumnInfo, InitColumnData, OrderPreservation, PartitionData,
        TableFunctionBuilder, TableFunctionCallbacks, TablePartitioningCallbacks,
    },
    types::{List, TimestampTzValue},
};

use crate::backup::meta::{
    BackupStats, CollectionMeta, LevelAttribution, read_backup_meta, read_collections,
};

use super::output::{constant_string, normalize_root, write_list, write_scalar, write_str};

struct BackupsFunction;

struct BindData {
    root: String,
}

struct GlobalState {
    backup_dirs: Vec<String>,
    next_backup: AtomicUsize,
}

struct LocalState {
    /// Sorted index of the backup emitted by this worker's latest `exec` call.
    batch_index: Option<usize>,
}

const META_SUFFIX: &str = "/meta/backup_meta.json";

impl TableFunctionCallbacks for BackupsFunction {
    type BindData = BindData;
    type GlobalState = GlobalState;
    type LocalState = LocalState;

    fn bind(
        &self,
        context: &Context,
        arguments: BindArguments<'_>,
        bind_handle: BindFunctionHandle<'_>,
    ) -> Result<Self::BindData> {
        let root = normalize_root(constant_string(&arguments, 0, "root_path")?);

        bind_handle.set_order(OrderPreservation::Insertion)?;
        BackupRow::bind_columns(context, &bind_handle)?;

        Ok(BindData { root })
    }

    fn init_global_state(
        &self,
        context: &Context,
        bind_data: &Self::BindData,
        _column_data: InitColumnData<'_>,
    ) -> Result<Option<Self::GlobalState>> {
        let fs = FileSystem::new(context)?;
        // DuckDB's v2 C API exposes glob rather than directory listing; httpfs
        // evaluates this pattern hierarchically by delimiter per level.
        let mut backup_dirs: Vec<String> = fs
            .glob(&format!("{}/*{META_SUFFIX}", bind_data.root))?
            .into_iter()
            .filter_map(|meta_path| meta_path.strip_suffix(META_SUFFIX).map(str::to_string))
            .collect();
        backup_dirs.sort();

        Ok(Some(GlobalState {
            backup_dirs,
            next_backup: AtomicUsize::new(0),
        }))
    }

    fn max_threads(
        &self,
        _context: &Context,
        _bind_data: &Self::BindData,
        global_state: Option<&Self::GlobalState>,
        _column_data: InitColumnData<'_>,
    ) -> Result<Option<NonZeroUsize>> {
        Ok(global_state.and_then(|global| NonZeroUsize::new(global.backup_dirs.len())))
    }

    fn init_local_state(
        &self,
        _context: &Context,
        _bind_data: &Self::BindData,
        _global_state: Option<&Self::GlobalState>,
        _column_data: InitColumnData<'_>,
    ) -> Result<Option<Self::LocalState>> {
        Ok(Some(LocalState { batch_index: None }))
    }

    fn exec(
        &self,
        context: &Context,
        _bind_data: &Self::BindData,
        local_state: Option<&mut Self::LocalState>,
        global_state: Option<&Self::GlobalState>,
        output: &mut DataChunk<'_>,
        _column_info: ExecColumnInfo<'_>,
    ) -> Result<()> {
        let Some(global) = global_state else {
            return Err(Error::api_error("backups global state missing"));
        };
        let Some(local) = local_state else {
            return Err(Error::api_error("backups local state missing"));
        };
        let index = global.next_backup.fetch_add(1, Ordering::Relaxed);

        if index >= global.backup_dirs.len() {
            return output.get_vector_at_mut::<String>(0)?.set_size(0);
        }

        let dir = global.backup_dirs[index].as_str();
        let fs = FileSystem::new(context)?;
        BackupRow::read(&fs, dir)?.write(output)?;

        local.batch_index = Some(index);

        Ok(())
    }
}

impl TablePartitioningCallbacks for BackupsFunction {
    fn partition_data(
        &self,
        _context: &Context,
        _bind_data: &Self::BindData,
        local_state: Option<&mut Self::LocalState>,
        _global_state: Option<&Self::GlobalState>,
        _partition_data: PartitionData<'_>,
    ) -> Result<usize> {
        local_state
            .and_then(|local| local.batch_index)
            .ok_or_else(|| Error::api_error("backups partition_data requested before any batch"))
    }
}

struct BackupRow {
    path: String,
    name: Option<String>,
    id: Option<String>,
    milvus_version: Option<String>,
    format: String,
    created_at: Option<TimestampTzValue>,
    backup_timestamp: Option<u64>,
    size_bytes: Option<i64>,
    databases: Option<Vec<String>>,
    collection_names: Option<Vec<String>>,
    collection_count: Option<i64>,
    stats: BackupStats,
    has_rbac: Option<bool>,
}

impl BackupRow {
    fn bind_columns(context: &Context, bind_handle: &BindFunctionHandle<'_>) -> Result<()> {
        bind_handle.add_result_column("path", &String::logical_type(context)?)?;
        bind_handle.add_result_column("name", &String::logical_type(context)?)?;
        bind_handle.add_result_column("id", &String::logical_type(context)?)?;
        bind_handle.add_result_column("milvus_version", &String::logical_type(context)?)?;
        bind_handle.add_result_column("format", &String::logical_type(context)?)?;
        bind_handle.add_result_column("created_at", &TimestampTzValue::logical_type(context)?)?;
        bind_handle.add_result_column("backup_timestamp", &u64::logical_type(context)?)?;
        bind_handle.add_result_column("size_bytes", &i64::logical_type(context)?)?;
        bind_handle.add_result_column("databases", &List::<String>::logical_type(context)?)?;
        bind_handle
            .add_result_column("collection_names", &List::<String>::logical_type(context)?)?;
        bind_handle.add_result_column("collection_count", &i64::logical_type(context)?)?;
        bind_handle.add_result_column("partition_count", &i64::logical_type(context)?)?;
        bind_handle.add_result_column("segment_count", &i64::logical_type(context)?)?;
        bind_handle.add_result_column("num_rows_inserted", &i64::logical_type(context)?)?;
        bind_handle.add_result_column("has_delete_logs", &bool::logical_type(context)?)?;
        bind_handle.add_result_column("has_rbac", &bool::logical_type(context)?)?;
        Ok(())
    }

    fn read(fs: &FileSystem, dir: &str) -> Result<Self> {
        let meta = read_backup_meta(fs, dir, None)?;
        let is_snapshot = meta.is_snapshot();
        let format = meta.format_name().to_string();
        let has_rbac = meta.has_rbac();

        let colls = read_collections(fs, dir, is_snapshot)?;

        // `start_time` is ms (older writer); newer writers stamp per-collection
        // `backup_physical_timestamp` in seconds.
        let created_at = meta
            .start_time
            .and_then(|ms| ms.checked_mul(1_000))
            .map(TimestampTzValue)
            .or_else(|| {
                colls
                    .as_ref()?
                    .iter()
                    .filter_map(|coll| coll.backup_physical_timestamp)
                    .max()
                    .and_then(|s| i64::try_from(s).ok())
                    .and_then(|s| s.checked_mul(1_000_000))
                    .map(TimestampTzValue)
            });

        let backup_timestamp = meta.backup_timestamp.or_else(|| {
            colls
                .as_ref()?
                .iter()
                .filter_map(|coll| coll.backup_timestamp)
                .max()
        });

        let databases = meta
            .database_backups
            .map(|dbs| dbs.into_iter().filter_map(|db| db.db_name).collect())
            .or_else(|| {
                colls.as_ref().map(|colls| {
                    let mut names = Vec::new();
                    for name in colls.iter().filter_map(|coll| coll.db_name.clone()) {
                        if !names.contains(&name) {
                            names.push(name);
                        }
                    }
                    names
                })
            });

        let collection_names = colls.as_ref().map(|colls| {
            colls
                .iter()
                .filter_map(CollectionMeta::qualified_name)
                .collect()
        });
        let collection_count = colls.as_ref().map(|colls| colls.len() as i64);

        let stats = if is_snapshot {
            BackupStats::from_snapshot(fs, dir, colls.as_deref())
        } else {
            LevelAttribution::load(fs, dir)?.backup_stats(colls.as_deref())
        };

        Ok(BackupRow {
            path: dir.to_string(),
            name: meta.name,
            id: meta.id,
            milvus_version: meta.milvus_version,
            format,
            created_at,
            backup_timestamp,
            size_bytes: meta.size,
            databases,
            collection_names,
            collection_count,
            stats,
            has_rbac,
        })
    }

    fn write(&self, output: &mut DataChunk<'_>) -> Result<()> {
        write_str(output, 0, Some(self.path.as_str()))?;
        write_str(output, 1, self.name.as_deref())?;
        write_str(output, 2, self.id.as_deref())?;
        write_str(output, 3, self.milvus_version.as_deref())?;
        write_str(output, 4, Some(self.format.as_str()))?;
        write_scalar(output, 5, self.created_at)?;
        write_scalar(output, 6, self.backup_timestamp)?;
        write_scalar(output, 7, self.size_bytes)?;
        write_list(output, 8, self.databases.as_deref())?;
        write_list(output, 9, self.collection_names.as_deref())?;
        write_scalar(output, 10, self.collection_count)?;
        write_scalar(output, 11, self.stats.partition_count)?;
        write_scalar(output, 12, self.stats.segment_count)?;
        write_scalar(output, 13, self.stats.num_rows_inserted)?;
        write_scalar(output, 14, self.stats.has_delete_logs)?;
        write_scalar(output, 15, self.has_rbac)?;
        Ok(())
    }
}

pub(super) fn register(extension: &Extension) -> Result<()> {
    TableFunctionBuilder::new(
        "milvus_backups",
        SignatureBuilder::new()
            .param(FunctionParameter::new::<String>("root_path"))
            .documentation(
                FunctionDocumentationBuilder::new()
                    .add_category("milvus")
                    .description(
                        "List all Milvus backups under a root directory (local path or object \
                         storage such as s3://). Returns one summary row per backup from \
                         metadata without scanning collection data.",
                    )
                    .add_example(
                        "list backups",
                        "SELECT * FROM milvus_backups('/mnt/milvus-backup')",
                    ),
            ),
        BackupsFunction,
    )
    .with_partitioning()
    .register(extension)
}
