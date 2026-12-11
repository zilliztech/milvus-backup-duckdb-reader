//! `milvus_backup_scan(root_path, backup_name, collection)` and
//! `milvus_backup_scan(path, collection)` — read the rows of one collection
//! straight out of a Milvus backup.
//!
//! Two overloads share one execution path via `ScanFunction { at_path }`:
//! the three-key form locates the backup as `{root_path}/{backup_name}`, while
//! the two-key form `(path, collection)` takes the backup directory itself.
//!
//! Lifecycle alignment with DuckDB's pull-based `TableFunction`:
//! * `bind`: reads only `backup_meta.json` and `collection_meta.json` to
//!   declare output columns (`EXPLAIN` / `DESCRIBE` never open manifests or
//!   segment metadata).
//! * `init_global_state`: expands segment splits (including Snapshot Avro
//!   manifests) and loads collection-level L0 tombstones shared across workers.
//! * `claim_batch` + `exec`: workers claim one segment split at a time, lazily
//!   load that segment's own deltalogs, stream Parquet pages through
//!   [`cursor::TaskCursor`], and write directly into DuckDB's `DataChunk` via
//!   [`sink`].

mod cursor;
mod decode;
mod sink;

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use duckdb_neo::{
    Error, Result,
    bind_arguments::BindArguments,
    connection::Context,
    data_chunk::DataChunk,
    extension::Extension,
    file::FileSystem,
    signature::{
        FunctionDocumentationBuilder, FunctionParameter, FunctionParameterKind, SignatureBuilder,
    },
    table_function::{
        BindFunctionHandle, ExecColumnInfo, InitColumnData, OrderPreservation,
        TableClaimBatchCallbacks, TableFunctionBuilder, TableFunctionCallbacks,
    },
};

use crate::backup::meta::{
    CollectionSplits, SegmentSplit, SplitSource, read_backup_meta, read_required_collections,
    resolve_collection,
};
use crate::backup::schema::{self, MilvusField, TargetKind};
use crate::format::tombstone::Tombstones;
use crate::io::{FileView, open_first_candidate};

use super::output::{backup_dir, constant_string, normalize_root, optional_bool, set_column_size};

use cursor::TaskCursor;
use sink::logical_type_for;

struct ScanFunction {
    at_path: bool,
}

/// Maximum rows produced per exec call; matches DuckDB's standard vector
/// size, keeping output chunks aligned with the engine's expectations.
const CHUNK_ROWS: usize = 2048;

// --- bind-time data ---------------------------------------------------------

struct BindData {
    /// Declared output columns in order: system columns first (when
    /// requested), then user fields in schema order.
    columns: Vec<OutputColumn>,
    /// Lightweight handle expanded into segment splits in `init_global_state`.
    split_source: SplitSource,
    collection_arg: String,
    apply_deletes: bool,
    pk_field_id: Option<i64>,
    dir: String,
}

struct OutputColumn {
    name: String,
    source: ColumnSource,
    target: TargetKind,
}

#[derive(Clone)]
enum ColumnSource {
    /// Field 0 (RowID), exposed by `include_system`.
    RowId,
    /// Field 1 (Timestamp), exposed by `include_system`.
    Timestamp,
    Field(MilvusField),
}

impl ColumnSource {
    fn field_id(&self) -> i64 {
        match self {
            ColumnSource::RowId => 0,
            ColumnSource::Timestamp => 1,
            ColumnSource::Field(field) => field.field_id,
        }
    }
}

// --- duckdb-neo plumbing ----------------------------------------------------

struct GlobalState {
    /// Data segments sorted by segment id for deterministic claiming; L0
    /// segments are collection-wide tombstone sources, not splits.
    splits: Vec<SegmentSplit>,
    next_task: AtomicUsize,
    rows_done: AtomicU64,
    estimated_rows: u64,
    /// Collection-level L0 (and insert-less segment) tombstones shared across
    /// all workers; segment-local deltalogs are loaded lazily per split in
    /// `LocalState`.
    global_tombstones: Option<Arc<Tombstones>>,
}

struct LocalState {
    task_index: Option<usize>,
    cursor: Option<TaskCursor>,
}

impl TableFunctionCallbacks for ScanFunction {
    type BindData = BindData;
    type GlobalState = GlobalState;
    type LocalState = LocalState;

    fn bind(
        &self,
        context: &Context,
        arguments: BindArguments<'_>,
        bind_handle: BindFunctionHandle<'_>,
    ) -> Result<Self::BindData> {
        let (dir, collection_index) = if self.at_path {
            let path = normalize_root(constant_string(&arguments, 0, "path")?);
            (path, 1)
        } else {
            let root = normalize_root(constant_string(&arguments, 0, "root_path")?);
            let backup_name = constant_string(&arguments, 1, "backup_name")?;
            (backup_dir(&root, &backup_name)?, 2)
        };
        bind_after_dir(context, &arguments, &dir, collection_index, bind_handle)
    }

    fn init_global_state(
        &self,
        context: &Context,
        bind_data: &Self::BindData,
        _column_data: InitColumnData<'_>,
    ) -> Result<Option<Self::GlobalState>> {
        let fs = FileSystem::new(context)?;
        let splits = CollectionSplits::load(&fs, &bind_data.dir, &bind_data.split_source)?;

        if bind_data.apply_deletes && bind_data.pk_field_id.is_none() && splits.has_deletes() {
            return Err(Error::invalid_input(format!(
                "collection {} has delete logs but its schema has no primary \
                 key field; pass apply_deletes = false to read raw rows",
                bind_data.collection_arg
            )));
        }

        let global_tombstones =
            if bind_data.apply_deletes && !splits.global_delta_sources.is_empty() {
                let built = load_tombstones(&fs, &bind_data.dir, &splits.global_delta_sources)?;
                (!built.is_empty()).then(|| Arc::new(built))
            } else {
                None
            };

        Ok(Some(GlobalState {
            splits: splits.segments,
            next_task: AtomicUsize::new(0),
            rows_done: AtomicU64::new(0),
            estimated_rows: splits.estimated_rows,
            global_tombstones,
        }))
    }

    fn max_threads(
        &self,
        _context: &Context,
        _bind_data: &Self::BindData,
        global_state: Option<&Self::GlobalState>,
        _column_data: InitColumnData<'_>,
    ) -> Result<Option<NonZeroUsize>> {
        Ok(global_state.and_then(|global| NonZeroUsize::new(global.splits.len())))
    }

    fn init_local_state(
        &self,
        _context: &Context,
        _bind_data: &Self::BindData,
        _global_state: Option<&Self::GlobalState>,
        _column_data: InitColumnData<'_>,
    ) -> Result<Option<Self::LocalState>> {
        Ok(Some(LocalState {
            task_index: None,
            cursor: None,
        }))
    }

    fn progress(
        &self,
        _context: &Context,
        _bind_data: &Self::BindData,
        global_state: Option<&Self::GlobalState>,
    ) -> Result<Option<f64>> {
        let Some(global) = global_state else {
            return Ok(None);
        };
        if global.estimated_rows == 0 {
            return Ok(None);
        }
        let done = global.rows_done.load(Ordering::Relaxed);
        Ok(Some((done as f64 / global.estimated_rows as f64).min(1.0)))
    }

    fn exec(
        &self,
        context: &Context,
        bind_data: &Self::BindData,
        local_state: Option<&mut Self::LocalState>,
        global_state: Option<&Self::GlobalState>,
        output: &mut DataChunk<'_>,
        column_info: ExecColumnInfo<'_>,
    ) -> Result<()> {
        let Some(local) = local_state else {
            return Err(Error::api_error("scan local state missing"));
        };
        let Some(global) = global_state else {
            return Err(Error::api_error("scan global state missing"));
        };
        let Some(task_index) = local
            .task_index
            .filter(|index| *index < global.splits.len())
        else {
            // Claimed past the end: nothing to produce.
            for out_index in 0..column_info.count()? {
                set_column_size(output, out_index, 0)?;
            }
            return Ok(());
        };

        // Output position -> declared column index.
        let projection: Vec<usize> = (0..column_info.count()?)
            .map(|position| column_info.get_column_index(position))
            .collect::<Result<Vec<_>>>()?;

        let global_tombstones = global.global_tombstones.as_deref();
        let cursor = match &mut local.cursor {
            Some(cursor) => cursor,
            cursor @ None => {
                let fs = FileSystem::new(context)?;
                cursor.insert(TaskCursor::open(
                    &fs,
                    &bind_data.dir,
                    &bind_data.columns,
                    bind_data.pk_field_id,
                    &global.splits[task_index],
                    &projection,
                    bind_data.apply_deletes,
                    global_tombstones,
                )?)
            }
        };

        let rows = cursor.fill_chunk(
            &bind_data.columns,
            &projection,
            global_tombstones,
            output,
            CHUNK_ROWS,
        )?;
        if rows == 0 {
            for out_index in 0..projection.len() {
                set_column_size(output, out_index, 0)?;
            }
        }
        global
            .rows_done
            .fetch_add(rows as u64, Ordering::Relaxed);
        Ok(())
    }
}

impl TableClaimBatchCallbacks for ScanFunction {
    /// `claim_batch` runs before a thread's first `exec` and after every `exec`
    /// that produced zero rows (split finished) — each call advances to the
    /// next split and drops the previous split's local cursor/tombstones. File
    /// opening happens lazily in `exec` so this callback never blocks other
    /// threads on I/O.
    fn claim_batch(
        &self,
        _context: &Context,
        _bind_data: &Self::BindData,
        local_state: Option<&mut Self::LocalState>,
        global_state: Option<&Self::GlobalState>,
    ) -> Result<bool> {
        let Some(local) = local_state else {
            return Err(Error::api_error("scan local state missing"));
        };
        let Some(global) = global_state else {
            return Err(Error::api_error("scan global state missing"));
        };
        let claimed = global.next_task.fetch_add(1, Ordering::Relaxed);
        if claimed >= global.splits.len() {
            local.task_index = None;
            local.cursor = None;
            return Ok(false);
        }
        local.task_index = Some(claimed);
        local.cursor = None;
        Ok(true)
    }
}

// --- bind -------------------------------------------------------------------

/// Shared bind tail for both overloads: everything after the backup
/// directory is known. `collection` and the named options sit one slot earlier
/// in the two-argument (`path`) form.
fn bind_after_dir(
    context: &Context,
    arguments: &BindArguments<'_>,
    dir: &str,
    collection_index: usize,
    bind_handle: BindFunctionHandle<'_>,
) -> Result<BindData> {
    let collection = constant_string(arguments, collection_index, "collection")?;
    let apply_deletes = optional_bool(arguments, collection_index + 1, "apply_deletes", true)?;
    let include_system = optional_bool(arguments, collection_index + 2, "include_system", false)?;
    bind_impl(
        context,
        dir,
        &collection,
        apply_deletes,
        include_system,
        bind_handle,
    )
}

fn bind_impl(
    context: &Context,
    dir: &str,
    collection_arg: &str,
    apply_deletes: bool,
    include_system: bool,
    bind_handle: BindFunctionHandle<'_>,
) -> Result<BindData> {
    let fs = FileSystem::new(context)?;
    let backup_meta = read_backup_meta(
        &fs,
        dir,
        Some("milvus_backup_scan(root_path, backup_name, collection)"),
    )?;
    let is_snapshot = backup_meta.is_snapshot();

    let colls = read_required_collections(&fs, dir, is_snapshot)?;
    let target = resolve_collection(&colls, collection_arg)?;
    let split_source = SplitSource::from_collection(is_snapshot, collection_arg, target)?;

    let fields =
        schema::parse_fields(target.schema.as_ref().and_then(|schema| schema.fields.as_deref()))?;
    if fields.is_empty() {
        return Err(Error::invalid_input(format!(
            "collection {collection_arg} has an empty schema"
        )));
    }
    let pk_field_id = fields
        .iter()
        .find(|field| field.is_primary_key)
        .map(|field| field.field_id);

    let mut columns: Vec<OutputColumn> = Vec::new();
    if include_system {
        columns.push(OutputColumn {
            name: "__row_id".to_string(),
            source: ColumnSource::RowId,
            target: TargetKind::BigInt,
        });
        columns.push(OutputColumn {
            name: "__timestamp".to_string(),
            source: ColumnSource::Timestamp,
            target: TargetKind::BigInt,
        });
    }
    for field in &fields {
        columns.push(OutputColumn {
            name: field.name.clone(),
            source: ColumnSource::Field(field.clone()),
            target: schema::target_kind(field)?,
        });
    }

    bind_handle.set_order(OrderPreservation::None)?;
    for column in &columns {
        let logical = logical_type_for(context, &column.target)?;
        bind_handle.add_result_column(&column.name, &logical)?;
    }

    Ok(BindData {
        columns,
        split_source,
        collection_arg: collection_arg.to_string(),
        apply_deletes,
        pk_field_id,
        dir: dir.to_string(),
    })
}

/// Build a tombstone map from a set of backup-relative deltalog candidate lists.
fn load_tombstones(
    fs: &FileSystem<'_>,
    dir: &str,
    delta_sources: &[Vec<String>],
) -> Result<Tombstones> {
    let mut tombstones = Tombstones::default();
    for candidates in delta_sources {
        let (path, file) = open_first_candidate(fs, dir, candidates)?;
        let view = FileView::from_file(file)?;
        let entries = Tombstones::read_file(&view).map_err(|error| {
            Error::invalid_input(format!("failed to read delta log {path}: {error}"))
        })?;
        for (pk, ts) in entries {
            tombstones.record(pk, ts);
        }
    }
    Ok(tombstones)
}

// --- registration -----------------------------------------------------------

pub(super) fn register(extension: &Extension) -> Result<()> {
    TableFunctionBuilder::new(
        "milvus_backup_scan",
        SignatureBuilder::new()
            .param(FunctionParameter::new::<String>("root_path"))
            .param(FunctionParameter::new::<String>("backup_name"))
            .param(FunctionParameter::new::<String>("collection"))
            .param(
                FunctionParameter::with_default::<bool>("apply_deletes", true)
                    .kind(FunctionParameterKind::Named),
            )
            .param(
                FunctionParameter::with_default::<bool>("include_system", false)
                    .kind(FunctionParameterKind::Named),
            )
            .documentation(
                FunctionDocumentationBuilder::new()
                    .add_category("milvus")
                    .description(
                        "Read the rows of a Milvus collection from a backup (given a root \
                         directory and backup name). Deleted rows are excluded by default (pass \
                         apply_deletes = false to include them, or include_system = true to \
                         add __row_id and __timestamp); float vectors return as FLOAT[dim] \
                         arrays and sparse vectors as STRUCT(indices, values).",
                    )
                    .add_example(
                        "scan a collection",
                        "SELECT * FROM milvus_backup_scan('/mnt/milvus-backup', \
                         'backup_20260101', 'messages')",
                    )
                    .add_example(
                        "count rows without decoding vectors",
                        "SELECT count(*) FROM milvus_backup_scan('/mnt/milvus-backup', \
                         'backup_20260101', 'messages')",
                    ),
            ),
        ScanFunction { at_path: false },
    )
    .with_projection_pushdown(true)
    .with_claim_batch()
    .with_progress()
    .register(extension)?;

    // Overload: address the backup directory directly, without naming a root.
    TableFunctionBuilder::new(
        "milvus_backup_scan",
        SignatureBuilder::new()
            .param(FunctionParameter::new::<String>("path"))
            .param(FunctionParameter::new::<String>("collection"))
            .param(
                FunctionParameter::with_default::<bool>("apply_deletes", true)
                    .kind(FunctionParameterKind::Named),
            )
            .param(
                FunctionParameter::with_default::<bool>("include_system", false)
                    .kind(FunctionParameterKind::Named),
            )
            .documentation(
                FunctionDocumentationBuilder::new()
                    .add_category("milvus")
                    .description(
                        "Read the rows of a Milvus collection from the backup at path. Deleted \
                         rows are excluded by default (pass apply_deletes = false to include \
                         them, or include_system = true to add __row_id and __timestamp); float \
                         vectors return as FLOAT[dim] arrays and sparse vectors as \
                         STRUCT(indices, values).",
                    )
                    .add_example(
                        "scan a collection of a backup directory",
                        "SELECT * FROM milvus_backup_scan('/mnt/milvus-backup/backup_20260101', \
                         'messages')",
                    ),
            ),
        ScanFunction { at_path: true },
    )
    .with_projection_pushdown(true)
    .with_claim_batch()
    .with_progress()
    .register(extension)
}
