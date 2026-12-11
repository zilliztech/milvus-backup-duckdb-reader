//! `milvus_backup_collections(root_path, backup_name)` and
//! `milvus_backup_collections(path)` — one row per collection inside a single
//! Milvus backup.
//!
//! Lifecycle alignment:
//! * `bind`: validates arguments and declares the static output schema with
//!   zero I/O (`EXPLAIN` / `DESCRIBE` never touch local disk or S3).
//! * `init_global_state`: reads `backup_meta.json`, `collection_meta.json`,
//!   and (for binlog backups) `partition_meta.json` + `segment_meta.json`.
//! * `exec` + `partition_data`: workers claim one collection at a time in
//!   parallel, resolve per-collection stats (reading snapshot bundle metadata
//!   JSON concurrently across threads), and report its metadata index as the
//!   batch index so insertion-order preservation yields rows in
//!   `collection_meta.json` order without serializing I/O.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};

use duckdb_neo::{
    AsDuckDB, DuckDBType, Error, Result,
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
    types::List,
};

use crate::backup::meta::{
    CollectionMeta, CollectionStats, LevelAttribution, read_backup_meta, read_required_collections,
};
use crate::backup::schema::{consistency_level_name, data_type_name};

use super::output::{
    backup_dir, constant_string, normalize_root, write_list, write_scalar, write_str,
};

struct CollectionsFunction {
    at_path: bool,
}

struct BindData {
    dir: String,
    provided_name: Option<String>,
}

struct GlobalState {
    backup_name: Option<String>,
    backup_timestamp: Option<u64>,
    colls: Vec<CollectionMeta>,
    levels: Option<LevelAttribution>,
    next_collection: AtomicUsize,
}

struct LocalState {
    /// Index of the collection emitted by this worker's latest `exec` call.
    batch_index: Option<usize>,
}

impl TableFunctionCallbacks for CollectionsFunction {
    type BindData = BindData;
    type GlobalState = GlobalState;
    type LocalState = LocalState;

    fn bind(
        &self,
        context: &Context,
        arguments: BindArguments<'_>,
        bind_handle: BindFunctionHandle<'_>,
    ) -> Result<Self::BindData> {
        let (dir, provided_name) = if self.at_path {
            let path = normalize_root(constant_string(&arguments, 0, "path")?);
            (path, None)
        } else {
            let root = normalize_root(constant_string(&arguments, 0, "root_path")?);
            let backup_name = constant_string(&arguments, 1, "backup_name")?;
            let dir = backup_dir(&root, &backup_name)?;
            (dir, Some(backup_name))
        };

        bind_handle.set_order(OrderPreservation::Insertion)?;
        CollectionRow::bind_columns(context, &bind_handle)?;

        Ok(BindData { dir, provided_name })
    }

    fn init_global_state(
        &self,
        context: &Context,
        bind_data: &Self::BindData,
        _column_data: InitColumnData<'_>,
    ) -> Result<Option<Self::GlobalState>> {
        let fs = FileSystem::new(context)?;
        let backup_meta = read_backup_meta(
            &fs,
            &bind_data.dir,
            Some("milvus_backup_collections(root_path, backup_name)"),
        )?;
        let is_snapshot = backup_meta.is_snapshot();
        let colls = read_required_collections(&fs, &bind_data.dir, is_snapshot)?;
        let levels = if is_snapshot {
            None
        } else {
            Some(LevelAttribution::load(&fs, &bind_data.dir)?)
        };
        let backup_name = bind_data.provided_name.clone().or(backup_meta.name);
        let backup_timestamp = backup_meta.backup_timestamp;

        Ok(Some(GlobalState {
            backup_name,
            backup_timestamp,
            colls,
            levels,
            next_collection: AtomicUsize::new(0),
        }))
    }

    fn max_threads(
        &self,
        _context: &Context,
        _bind_data: &Self::BindData,
        global_state: Option<&Self::GlobalState>,
        _column_data: InitColumnData<'_>,
    ) -> Result<Option<NonZeroUsize>> {
        Ok(global_state.and_then(|global| NonZeroUsize::new(global.colls.len())))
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
        bind_data: &Self::BindData,
        local_state: Option<&mut Self::LocalState>,
        global_state: Option<&Self::GlobalState>,
        output: &mut DataChunk<'_>,
        _column_info: ExecColumnInfo<'_>,
    ) -> Result<()> {
        let Some(global) = global_state else {
            return Err(Error::api_error("collections global state missing"));
        };
        let Some(local) = local_state else {
            return Err(Error::api_error("collections local state missing"));
        };
        let index = global.next_collection.fetch_add(1, Ordering::Relaxed);

        if index >= global.colls.len() {
            return output.get_vector_at_mut::<String>(0)?.set_size(0);
        }

        let coll = &global.colls[index];
        CollectionRow::read(context, &bind_data.dir, global, coll)?.write(output)?;

        local.batch_index = Some(index);

        Ok(())
    }
}

impl TablePartitioningCallbacks for CollectionsFunction {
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
            .ok_or_else(|| {
                Error::api_error("collections partition_data requested before any batch")
            })
    }
}

#[derive(AsDuckDB)]
#[duckdb(writer)]
struct IndexEntry {
    index_name: Option<String>,
    index_type: Option<String>,
    field_name: Option<String>,
}

#[derive(AsDuckDB)]
#[duckdb(writer)]
struct FieldEntry {
    name: Option<String>,
    field_id: Option<i64>,
    data_type: Option<String>,
    is_primary_key: Option<bool>,
    element_type: Option<String>,
    dim: Option<i64>,
    auto_id: Option<bool>,
    is_dynamic: Option<bool>,
}

struct CollectionRow<'a> {
    backup_name: Option<&'a str>,
    db_name: Option<&'a str>,
    collection_name: Option<&'a str>,
    collection_id: Option<i64>,
    backup_timestamp: Option<u64>,
    backup_physical_timestamp: Option<u64>,
    shards_num: Option<i64>,
    consistency_level: Option<String>,
    size_bytes: Option<i64>,
    stats: CollectionStats,
    has_index: Option<bool>,
    aliases: Option<&'a [String]>,
    indexes: Option<Vec<IndexEntry>>,
    fields: Option<Vec<FieldEntry>>,
}

impl<'a> CollectionRow<'a> {
    fn bind_columns(context: &Context, bind_handle: &BindFunctionHandle<'_>) -> Result<()> {
        bind_handle.add_result_column("backup_name", &String::logical_type(context)?)?;
        bind_handle.add_result_column("db_name", &String::logical_type(context)?)?;
        bind_handle.add_result_column("collection_name", &String::logical_type(context)?)?;
        bind_handle.add_result_column("collection_id", &i64::logical_type(context)?)?;
        bind_handle.add_result_column("backup_timestamp", &u64::logical_type(context)?)?;
        bind_handle.add_result_column("backup_physical_timestamp", &u64::logical_type(context)?)?;
        bind_handle.add_result_column("shards_num", &i64::logical_type(context)?)?;
        bind_handle.add_result_column("consistency_level", &String::logical_type(context)?)?;
        bind_handle.add_result_column("size_bytes", &i64::logical_type(context)?)?;
        bind_handle.add_result_column("partition_count", &i64::logical_type(context)?)?;
        bind_handle.add_result_column("segment_count", &i64::logical_type(context)?)?;
        bind_handle.add_result_column("num_rows_inserted", &i64::logical_type(context)?)?;
        bind_handle.add_result_column("has_delete_logs", &bool::logical_type(context)?)?;
        bind_handle.add_result_column("has_index", &bool::logical_type(context)?)?;
        bind_handle.add_result_column("aliases", &List::<String>::logical_type(context)?)?;
        bind_handle
            .add_result_column("partition_names", &List::<String>::logical_type(context)?)?;
        bind_handle.add_result_column("indexes", &List::<IndexEntry>::logical_type(context)?)?;
        bind_handle.add_result_column("fields", &List::<FieldEntry>::logical_type(context)?)?;
        Ok(())
    }

    fn read(
        context: &Context,
        dir: &str,
        global: &'a GlobalState,
        coll: &'a CollectionMeta,
    ) -> Result<Self> {
        let stats = match &global.levels {
            Some(levels) => levels.collection_stats(coll),
            None => {
                let fs = FileSystem::new(context)?;
                CollectionStats::from_snapshot(&fs, dir, coll)
            }
        };
        let backup_timestamp = coll.backup_timestamp.or(global.backup_timestamp);
        let consistency_level = coll.consistency_level.map(consistency_level_name);
        let indexes = coll.index_infos.as_ref().map(|infos| {
            infos
                .iter()
                .map(|info| IndexEntry {
                    index_name: info.index_name.clone(),
                    index_type: info.index_type.clone(),
                    field_name: info.field_name.clone(),
                })
                .collect()
        });
        let fields = coll.schema.as_ref().map(|schema| {
            schema
                .fields
                .as_deref()
                .unwrap_or_default()
                .iter()
                .map(|field| FieldEntry {
                    name: field.name.clone(),
                    field_id: field.field_id,
                    data_type: field.data_type.map(data_type_name),
                    is_primary_key: field.is_primary_key,
                    element_type: field.element_type.map(data_type_name),
                    dim: field.dim(),
                    auto_id: field.auto_id,
                    is_dynamic: field.is_dynamic,
                })
                .collect()
        });

        Ok(CollectionRow {
            backup_name: global.backup_name.as_deref(),
            db_name: coll.db_name.as_deref(),
            collection_name: coll.collection_name.as_deref(),
            collection_id: coll.collection_id,
            backup_timestamp,
            backup_physical_timestamp: coll.backup_physical_timestamp,
            shards_num: coll.shards_num,
            consistency_level,
            size_bytes: coll.size,
            stats,
            has_index: coll.has_index,
            aliases: coll.aliases.as_deref(),
            indexes,
            fields,
        })
    }

    fn write(&self, output: &mut DataChunk<'_>) -> Result<()> {
        write_str(output, 0, self.backup_name)?;
        write_str(output, 1, self.db_name)?;
        write_str(output, 2, self.collection_name)?;
        write_scalar(output, 3, self.collection_id)?;
        write_scalar(output, 4, self.backup_timestamp)?;
        write_scalar(output, 5, self.backup_physical_timestamp)?;
        write_scalar(output, 6, self.shards_num)?;
        write_str(output, 7, self.consistency_level.as_deref())?;
        write_scalar(output, 8, self.size_bytes)?;
        write_scalar(output, 9, self.stats.partition_count)?;
        write_scalar(output, 10, self.stats.segment_count)?;
        write_scalar(output, 11, self.stats.num_rows_inserted)?;
        write_scalar(output, 12, self.stats.has_delete_logs)?;
        write_scalar(output, 13, self.has_index)?;
        write_list(output, 14, self.aliases)?;
        write_list(output, 15, self.stats.partition_names.as_deref())?;
        write_list(output, 16, self.indexes.as_deref())?;
        write_list(output, 17, self.fields.as_deref())?;
        Ok(())
    }
}

pub(super) fn register(extension: &Extension) -> Result<()> {
    TableFunctionBuilder::new(
        "milvus_backup_collections",
        SignatureBuilder::new()
            .param(FunctionParameter::new::<String>("root_path"))
            .param(FunctionParameter::new::<String>("backup_name"))
            .documentation(
                FunctionDocumentationBuilder::new()
                    .add_category("milvus")
                    .description(
                        "List the collections in a Milvus backup (given a root directory and \
                         backup name), returning one row per collection with its schema, \
                         indexes, and metadata without scanning row data.",
                    )
                    .add_example(
                        "list collections of a backup",
                        "SELECT * FROM milvus_backup_collections('/mnt/milvus-backup', \
                         'backup_20260101')",
                    ),
            ),
        CollectionsFunction { at_path: false },
    )
    .with_partitioning()
    .register(extension)?;

    TableFunctionBuilder::new(
        "milvus_backup_collections",
        SignatureBuilder::new()
            .param(FunctionParameter::new::<String>("path"))
            .documentation(
                FunctionDocumentationBuilder::new()
                    .add_category("milvus")
                    .description(
                        "List the collections in the Milvus backup at path, returning one row per \
                         collection with its schema, indexes, and metadata without scanning row \
                         data.",
                    )
                    .add_example(
                        "list collections of a backup directory",
                        "SELECT * FROM \
                         milvus_backup_collections('/mnt/milvus-backup/backup_20260101')",
                    ),
            ),
        CollectionsFunction { at_path: true },
    )
    .with_partitioning()
    .register(extension)
}
