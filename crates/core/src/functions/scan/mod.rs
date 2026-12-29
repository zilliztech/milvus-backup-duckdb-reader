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
//! * `init_global_state`: resolves the pushed-down column projection, discovers
//!   data segments (including Snapshot Avro manifests), and loads
//!   collection-level L0 tombstones shared across workers.
//! * `claim_batch` + `exec`: workers claim one data segment at a time, lazily
//!   load that segment's own deltalogs, stream Parquet pages through
//!   [`cursor::SegmentCursor`], and write directly into DuckDB's `DataChunk` via
//!   [`sink`].

mod cursor;
mod decode;
mod sink;

use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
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
    CandidatePaths, CollectionData, DataSegment, DataSource, read_backup_meta, read_collections,
    resolve_collection,
};
use crate::backup::schema::{self, MilvusField, TargetKind};
use crate::format::tombstone::Tombstones;
use crate::io::FileView;

use super::output::{backup_dir, constant_string, normalize_root, optional_bool, set_column_size};

use cursor::SegmentCursor;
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
    /// Lightweight handle expanded into `CollectionData` in `init_global_state`.
    data_source: DataSource,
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

/// One column slot in DuckDB's projected output chunk paired with its index in
/// `BindData::columns`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ProjectedColumn {
    /// Column position in DuckDB's output `DataChunk` (`0..projection.len()`).
    output_index: usize,
    /// Index into `BindData::columns` (the schema declared at `bind` time).
    declared_index: usize,
}

/// Column projection pushed down by DuckDB for one scan.
///
/// Resolved once in `init_global_state` and shared across all worker threads
/// via `GlobalState` so `exec` does not re-query FFI or reallocate per chunk.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Projection {
    /// Output slot -> declared column index in `BindData::columns`.
    declared_indices: Vec<usize>,
}

impl Projection {
    fn from_init(column_data: &InitColumnData<'_>, declared_count: usize) -> Result<Self> {
        let count = column_data.count()?;
        let mut declared_indices = Vec::with_capacity(count);
        for output_index in 0..count {
            declared_indices.push(column_data.get_column_index(output_index)?);
        }
        Self::new(declared_indices, declared_count)
    }

    fn new(declared_indices: Vec<usize>, declared_count: usize) -> Result<Self> {
        for &declared_index in &declared_indices {
            if declared_index >= declared_count {
                return Err(Error::api_error(format!(
                    "projected column index {declared_index} out of bounds for \
                     {declared_count} declared columns"
                )));
            }
        }
        Ok(Self { declared_indices })
    }

    /// Whether `declared_index` (in `BindData::columns`) is requested by the query.
    fn is_projected(&self, declared_index: usize) -> bool {
        self.declared_indices.contains(&declared_index)
    }

    /// Iterate projected columns in DuckDB output order.
    fn columns(&self) -> impl Iterator<Item = ProjectedColumn> + '_ {
        self.declared_indices
            .iter()
            .enumerate()
            .map(|(output_index, &declared_index)| ProjectedColumn {
                output_index,
                declared_index,
            })
    }

    /// Mark every projected output column empty (0 rows), signaling to DuckDB
    /// that the current batch (segment) has no more rows to produce.
    fn clear_output(&self, output: &mut DataChunk<'_>) -> Result<()> {
        for output_index in 0..self.declared_indices.len() {
            set_column_size(output, output_index, 0)?;
        }
        Ok(())
    }
}

// --- duckdb-neo plumbing ----------------------------------------------------

struct GlobalState {
    /// Column projection pushed down by DuckDB, resolved once for all workers.
    projection: Projection,
    /// Data segments sorted by segment id for deterministic claiming; L0
    /// segments are tombstone sources (collection-wide or partition-scoped).
    segments: Vec<DataSegment>,
    next_segment: AtomicUsize,
    rows_done: AtomicU64,
    estimated_rows: u64,
    /// Collection-wide L0 (and insert-less segment) tombstones shared across
    /// all workers (empty when no collection-level L0 deletes apply);
    /// segment-local deltalogs are loaded lazily per segment in `LocalState`.
    l0_tombstones: Tombstones,
    /// Partition-scoped L0 (and insert-less segment) tombstones keyed by
    /// `partition_id > 0`, shared across all workers so multiple segments in
    /// the same partition reuse one map without re-reading.
    partition_l0_tombstones: HashMap<i64, Tombstones>,
}

impl GlobalState {
    fn partition_l0(&self, segment: &DataSegment) -> Option<&Tombstones> {
        segment
            .partition_id
            .and_then(|pid| self.partition_l0_tombstones.get(&pid))
    }
}

struct LocalState {
    segment_index: Option<usize>,
    cursor: Option<SegmentCursor>,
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
        let collection_arg = constant_string(&arguments, collection_index, "collection")?;
        let apply_deletes = optional_bool(&arguments, collection_index + 1, "apply_deletes", true)?;
        let include_system =
            optional_bool(&arguments, collection_index + 2, "include_system", false)?;

        let fs = FileSystem::new(context)?;
        let overload_hint = self
            .at_path
            .then_some("milvus_backup_scan(root_path, backup_name, collection)");
        let backup_meta = read_backup_meta(&fs, &dir, overload_hint)?;
        let is_snapshot = backup_meta.is_snapshot();

        let colls = read_collections(&fs, &dir, is_snapshot)?;
        let target = resolve_collection(&colls, &collection_arg)?;
        let data_source = DataSource::from_collection(is_snapshot, &collection_arg, target)?;

        let fields = schema::parse_fields(
            target
                .schema
                .as_ref()
                .and_then(|schema| schema.fields.as_deref()),
        )?;
        if fields.is_empty() {
            return Err(Error::invalid_input(format!(
                "collection {collection_arg} has an empty schema"
            )));
        }
        let pk_field_id = fields
            .iter()
            .find(|field| field.is_primary_key)
            .map(|field| field.field_id);

        let mut columns = Vec::with_capacity(fields.len() + if include_system { 2 } else { 0 });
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
        for field in fields {
            let target = schema::target_kind(&field)?;
            columns.push(OutputColumn {
                name: field.name.clone(),
                source: ColumnSource::Field(field),
                target,
            });
        }

        bind_handle.set_order(OrderPreservation::None)?;
        for column in &columns {
            let logical = logical_type_for(context, &column.target)?;
            bind_handle.add_result_column(&column.name, &logical)?;
        }

        Ok(BindData {
            columns,
            data_source,
            collection_arg,
            apply_deletes,
            pk_field_id,
            dir,
        })
    }

    fn init_global_state(
        &self,
        context: &Context,
        bind_data: &Self::BindData,
        column_data: InitColumnData<'_>,
    ) -> Result<Option<Self::GlobalState>> {
        let projection = Projection::from_init(&column_data, bind_data.columns.len())?;
        let fs = FileSystem::new(context)?;
        let data = CollectionData::load(&fs, &bind_data.dir, &bind_data.data_source)?;

        if bind_data.apply_deletes && bind_data.pk_field_id.is_none() && data.has_deletes() {
            return Err(Error::invalid_input(format!(
                "collection {} has delete logs but its schema has no primary \
                 key field; pass apply_deletes = false to read raw rows",
                bind_data.collection_arg
            )));
        }

        let (l0_tombstones, partition_l0_tombstones) = if bind_data.apply_deletes {
            let l0 = load_tombstones(&fs, &bind_data.dir, &data.l0_deltalogs)?;
            let active_partitions: HashSet<i64> = data
                .segments
                .iter()
                .filter_map(|segment| segment.partition_id)
                .collect();
            let mut by_partition = HashMap::new();
            for (partition_id, deltalogs) in &data.partition_l0_deltalogs {
                if !active_partitions.contains(partition_id) {
                    continue;
                }
                let tombstones = load_tombstones(&fs, &bind_data.dir, deltalogs)?;
                if !tombstones.is_empty() {
                    by_partition.insert(*partition_id, tombstones);
                }
            }
            (l0, by_partition)
        } else {
            (Tombstones::default(), HashMap::new())
        };

        Ok(Some(GlobalState {
            projection,
            segments: data.segments,
            next_segment: AtomicUsize::new(0),
            rows_done: AtomicU64::new(0),
            estimated_rows: data.estimated_rows,
            l0_tombstones,
            partition_l0_tombstones,
        }))
    }

    fn max_threads(
        &self,
        _context: &Context,
        _bind_data: &Self::BindData,
        global_state: Option<&Self::GlobalState>,
        _column_data: InitColumnData<'_>,
    ) -> Result<Option<NonZeroUsize>> {
        Ok(global_state.and_then(|global| NonZeroUsize::new(global.segments.len())))
    }

    fn init_local_state(
        &self,
        _context: &Context,
        _bind_data: &Self::BindData,
        _global_state: Option<&Self::GlobalState>,
        _column_data: InitColumnData<'_>,
    ) -> Result<Option<Self::LocalState>> {
        Ok(Some(LocalState {
            segment_index: None,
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
        _column_info: ExecColumnInfo<'_>,
    ) -> Result<()> {
        let Some(local) = local_state else {
            return Err(Error::api_error("scan local state missing"));
        };
        let Some(global) = global_state else {
            return Err(Error::api_error("scan global state missing"));
        };
        let Some(segment_index) = local
            .segment_index
            .filter(|index| *index < global.segments.len())
        else {
            // Claimed past the end: nothing to produce.
            global.projection.clear_output(output)?;
            return Ok(());
        };

        let segment = &global.segments[segment_index];
        let partition_l0 = global.partition_l0(segment);

        let cursor = match &mut local.cursor {
            Some(cursor) => cursor,
            cursor @ None => {
                let fs = FileSystem::new(context)?;
                cursor.insert(SegmentCursor::open(
                    &fs,
                    &bind_data.dir,
                    &bind_data.columns,
                    bind_data.pk_field_id,
                    segment,
                    &global.projection,
                    bind_data.apply_deletes,
                    &global.l0_tombstones,
                    partition_l0,
                )?)
            }
        };

        let rows = cursor.fill_chunk(
            &bind_data.columns,
            &global.projection,
            &global.l0_tombstones,
            partition_l0,
            output,
            CHUNK_ROWS,
        )?;
        if rows == 0 {
            global.projection.clear_output(output)?;
        }
        global
            .rows_done
            .fetch_add(rows as u64, Ordering::Relaxed);
        Ok(())
    }
}

impl TableClaimBatchCallbacks for ScanFunction {
    /// `claim_batch` runs before a thread's first `exec` and after every `exec`
    /// that produced zero rows (segment finished) — each call advances to the
    /// next segment and drops the previous segment's local cursor/tombstones.
    /// File opening happens lazily in `exec` so this callback never blocks
    /// other threads on I/O.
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
        let claimed = global.next_segment.fetch_add(1, Ordering::Relaxed);
        if claimed >= global.segments.len() {
            local.segment_index = None;
            local.cursor = None;
            return Ok(false);
        }
        local.segment_index = Some(claimed);
        local.cursor = None;
        Ok(true)
    }
}

/// Build a tombstone map from a set of backup-relative deltalog candidate lists.
fn load_tombstones(
    fs: &FileSystem<'_>,
    dir: &str,
    deltalogs: &[CandidatePaths],
) -> Result<Tombstones> {
    let mut tombstones = Tombstones::default();
    for candidates in deltalogs {
        let (path, file) = candidates.open(fs, dir)?;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn projection_maps_output_slots_to_declared_columns() {
        let projection = Projection::new(vec![3, 0], 4).unwrap();

        assert!(projection.is_projected(0));
        assert!(!projection.is_projected(1));
        assert!(!projection.is_projected(2));
        assert!(projection.is_projected(3));

        let mapped: Vec<ProjectedColumn> = projection.columns().collect();
        assert_eq!(
            mapped,
            vec![
                ProjectedColumn {
                    output_index: 0,
                    declared_index: 3,
                },
                ProjectedColumn {
                    output_index: 1,
                    declared_index: 0,
                },
            ]
        );
    }

    #[test]
    fn projection_rejects_out_of_bounds_declared_column() {
        assert!(Projection::new(vec![0, 4], 4).is_err());
    }
}
