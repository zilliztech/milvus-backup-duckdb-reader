//! Per-segment lockstep cursor: takes an already-attributed [`ResolvedSegment`],
//! lazily loads segment-local deltalog tombstones, streams Parquet pages into
//! columnar [`ColumnBatch`]es, filters tombstones without per-row allocations,
//! and writes surviving batches directly into DuckDB's `DataChunk`.

use std::collections::VecDeque;

use duckdb_neo::{Error, Result, data_chunk::DataChunk, file::FileSystem};

use crate::backup::meta::DataSegment;
use crate::backup::schema::{self, TargetKind};
use crate::backup::segment::{FieldChunk, ResolvedSegment};
use crate::format::parquet::{self, ChunkReader, Values};
use crate::format::tombstone::Tombstones;

use super::decode::{ColumnBatch, FlatBatch, ListBatch, SparseBatch, bytes_slice};
use super::sink::{RowSelection, write_all_null, write_column_batch};
use super::{ColumnSource, OutputColumn, ProjectedColumn, Projection, load_tombstones};

/// Per-segment execution state: one cursor per declared column (`AllNull` for
/// fields without files or unprojected columns), plus pk/timestamp cursors when
/// delete filtering is active. Filter cursors are appended after the declared
/// columns.
pub(super) struct SegmentCursor {
    segment_id: i64,
    columns: Vec<ColumnCursor>,
    /// Remaining rows to emit when every active cursor in `columns` is
    /// `AllNull` (e.g. projecting a schema-evolved field absent from an older
    /// segment with no delete filtering).
    null_only_remaining: usize,
    /// Indices into `columns` of the (pk, ts) filter cursors.
    filter: Option<(usize, usize)>,
    /// Tombstones belonging strictly to this segment (empty when none apply),
    /// loaded lazily when the worker claims the segment and dropped once the
    /// segment finishes.
    segment_tombstones: Tombstones,
    /// Reusable selection buffer of surviving relative row offsets.
    selection_buf: Vec<usize>,
}

impl SegmentCursor {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn open(
        fs: &FileSystem<'_>,
        dir: &str,
        declared_columns: &[OutputColumn],
        pk_field_id: Option<i64>,
        segment: &DataSegment,
        projection: &Projection,
        apply_deletes: bool,
        l0_tombstones: &Tombstones,
        partition_l0_tombstones: Option<&Tombstones>,
    ) -> Result<Self> {
        let segment_tombstones = if apply_deletes {
            load_tombstones(fs, dir, &segment.deltalogs)?
        } else {
            Tombstones::default()
        };
        let has_partition_l0 = partition_l0_tombstones.is_some_and(|t| !t.is_empty());
        let filtering = apply_deletes
            && (!l0_tombstones.is_empty() || has_partition_l0 || !segment_tombstones.is_empty());

        let resolved = ResolvedSegment::open(fs, dir, &segment.files)?;

        let mut columns: Vec<ColumnCursor> = Vec::with_capacity(declared_columns.len() + 2);
        let mut filter: Option<(usize, usize)> = None;

        for (declared_index, column) in declared_columns.iter().enumerate() {
            if !projection.is_projected(declared_index) {
                columns.push(ColumnCursor::AllNull);
                continue;
            }
            columns.push(build_column_cursor(&resolved, column));
        }

        if filtering {
            let pk_field_id = pk_field_id.ok_or_else(|| {
                Error::api_error("delete filtering without a primary key field")
            })?;
            let pk_field = declared_columns
                .iter()
                .find_map(|column| match &column.source {
                    ColumnSource::Field(field) if field.field_id == pk_field_id => {
                        Some(field.clone())
                    }
                    _ => None,
                })
                .ok_or_else(|| {
                    Error::invalid_input(format!(
                        "segment {}: primary key field {pk_field_id} is not in the schema",
                        segment.segment_id
                    ))
                })?;
            let pk_column = OutputColumn {
                name: format!("pk:{pk_field_id}"),
                target: schema::target_kind(&pk_field)?,
                source: ColumnSource::Field(pk_field),
            };
            let ts_column = OutputColumn {
                name: "__timestamp".to_string(),
                source: ColumnSource::Timestamp,
                target: TargetKind::BigInt,
            };
            let pk_cursor = build_column_cursor(&resolved, &pk_column);
            if matches!(pk_cursor, ColumnCursor::AllNull) {
                return Err(Error::invalid_input(format!(
                    "segment {}: primary key field {pk_field_id} has no binlog file",
                    segment.segment_id
                )));
            }
            let ts_cursor = build_column_cursor(&resolved, &ts_column);
            if matches!(ts_cursor, ColumnCursor::AllNull) {
                return Err(Error::invalid_input(format!(
                    "segment {}: has delete logs to apply but no timestamp log (field 1)",
                    segment.segment_id
                )));
            }
            filter = Some((columns.len(), columns.len() + 1));
            columns.push(pk_cursor);
            columns.push(ts_cursor);
        }

        let has_field_cursor = columns
            .iter()
            .any(|cursor| matches!(cursor, ColumnCursor::Field(_)));
        let null_only_remaining = if has_field_cursor {
            0
        } else {
            resolved.num_rows()
        };

        Ok(SegmentCursor {
            segment_id: segment.segment_id,
            columns,
            null_only_remaining,
            filter,
            segment_tombstones,
            selection_buf: Vec::new(),
        })
    }

    /// Fill `output` with up to `max_rows` surviving rows written directly from
    /// each column's current [`ColumnBatch`]. Returns `0` only when the entire
    /// segment is exhausted.
    pub(super) fn fill_chunk(
        &mut self,
        declared_columns: &[OutputColumn],
        projection: &Projection,
        l0_tombstones: &Tombstones,
        partition_l0_tombstones: Option<&Tombstones>,
        output: &mut DataChunk<'_>,
        max_rows: usize,
    ) -> Result<usize> {
        if self.null_only_remaining > 0 {
            let out_rows = self.null_only_remaining.min(max_rows);
            for ProjectedColumn {
                output_index,
                declared_index,
            } in projection.columns()
            {
                write_all_null(
                    output,
                    output_index,
                    &declared_columns[declared_index].target,
                    out_rows,
                )?;
            }
            self.null_only_remaining -= out_rows;
            return Ok(out_rows);
        }

        loop {
            let mut min_rem: Option<usize> = None;
            let mut exhausted_field: Option<String> = None;

            for column in &mut self.columns {
                if let ColumnCursor::Field(field) = column {
                    field.ensure_loaded()?;
                    let rem = field.remaining();
                    if rem > 0 {
                        min_rem = Some(match min_rem {
                            Some(current) => current.min(rem),
                            None => rem,
                        });
                    } else if exhausted_field.is_none() {
                        exhausted_field = Some(field.field_name.clone());
                    }
                }
            }

            let Some(min_rem) = min_rem else {
                return Ok(0);
            };
            // Cross-field alignment: every field-backed cursor must move in
            // lockstep; a cursor that ran dry while others still have rows means
            // a corrupt segment.
            if let Some(field_name) = exhausted_field {
                return Err(Error::invalid_input(format!(
                    "segment {}: row count mismatch between field logs ({field_name} ran out \
                     while other fields still have rows)",
                    self.segment_id
                )));
            }

            let step = min_rem.min(max_rows);

            // Evaluate delete filtering across the `step` rows in lockstep.
            let use_offsets = if let Some((pk_index, ts_index)) = self.filter {
                let pk_batch = expect_flat_filter(&self.columns[pk_index], self.segment_id, "primary key")?;
                let ts_batch = expect_flat_filter(&self.columns[ts_index], self.segment_id, "timestamp")?;
                self.selection_buf.clear();
                for offset in 0..step {
                    if !row_is_deleted(
                        pk_batch,
                        ts_batch,
                        offset,
                        l0_tombstones,
                        partition_l0_tombstones,
                        &self.segment_tombstones,
                    ) {
                        self.selection_buf.push(offset);
                    }
                }
                if self.selection_buf.is_empty() {
                    for column in &mut self.columns {
                        column.advance(step);
                    }
                    continue;
                }
                self.selection_buf.len() < step
            } else {
                false
            };

            let selection = if use_offsets {
                RowSelection::Offsets(&self.selection_buf)
            } else {
                RowSelection::Range(step)
            };
            let out_rows = selection.len();

            for ProjectedColumn {
                output_index,
                declared_index,
            } in projection.columns()
            {
                let target = &declared_columns[declared_index].target;
                match &self.columns[declared_index] {
                    ColumnCursor::AllNull => {
                        write_all_null(output, output_index, target, out_rows)?;
                    }
                    ColumnCursor::Field(field) => {
                        let Some(batch) = field.batch.as_ref() else {
                            return Err(Error::api_error(format!(
                                "segment {}: field {} cursor missing batch",
                                self.segment_id, field.field_name
                            )));
                        };
                        write_column_batch(
                            output,
                            output_index,
                            target,
                            &field.field_name,
                            batch,
                            selection,
                        )?;
                    }
                }
            }

            for column in &mut self.columns {
                column.advance(step);
            }
            return Ok(out_rows);
        }
    }
}

fn expect_flat_filter<'a>(
    column: &'a ColumnCursor,
    segment_id: i64,
    label: &str,
) -> Result<&'a FlatBatch> {
    match column {
        ColumnCursor::Field(field) => match field.batch.as_ref() {
            Some(ColumnBatch::Flat(flat)) => Ok(flat),
            _ => Err(Error::invalid_input(format!(
                "segment {segment_id}: {label} column is not a flat batch"
            ))),
        },
        ColumnCursor::AllNull => Err(Error::invalid_input(format!(
            "segment {segment_id}: pk/timestamp logs ended before data rows"
        ))),
    }
}

/// Check whether row `offset` (relative to `pk_batch.pos` / `ts_batch.pos`) is
/// killed by any of the three tombstone scopes — collection-wide L0, matching
/// partition-level L0, or segment-local deltalogs — borrowing `&str` directly
/// from the Parquet page without allocating.
#[inline]
fn row_is_deleted(
    pk_batch: &FlatBatch,
    ts_batch: &FlatBatch,
    offset: usize,
    l0: &Tombstones,
    partition_l0: Option<&Tombstones>,
    segment: &Tombstones,
) -> bool {
    let Some(ts_val_idx) = ts_batch.value_index(ts_batch.pos + offset) else {
        return false;
    };
    let Values::Int64(ts_values) = &ts_batch.values else {
        return false;
    };
    let Some(&insert_ts_raw) = ts_values.get(ts_val_idx) else {
        return false;
    };
    let insert_ts = insert_ts_raw as u64;

    let Some(pk_val_idx) = pk_batch.value_index(pk_batch.pos + offset) else {
        return false;
    };
    match &pk_batch.values {
        Values::Int64(ids) => {
            let Some(&id) = ids.get(pk_val_idx) else {
                return false;
            };
            l0.is_deleted_int(id, insert_ts)
                || partition_l0.is_some_and(|p| p.is_deleted_int(id, insert_ts))
                || segment.is_deleted_int(id, insert_ts)
        }
        Values::Bytes { .. } => {
            let Ok(bytes) = bytes_slice(&pk_batch.values, pk_val_idx, "pk") else {
                return false;
            };
            let Ok(text) = std::str::from_utf8(bytes) else {
                return false;
            };
            l0.is_deleted_str(text, insert_ts)
                || partition_l0.is_some_and(|p| p.is_deleted_str(text, insert_ts))
                || segment.is_deleted_str(text, insert_ts)
        }
        _ => false,
    }
}

enum ColumnCursor {
    /// The field has no binlog in this segment (schema evolution) or is
    /// unprojected: every row is NULL.
    AllNull,
    Field(Box<FieldCursor>),
}

impl ColumnCursor {
    #[inline]
    fn advance(&mut self, n: usize) {
        if let ColumnCursor::Field(cursor) = self {
            cursor.advance(n);
        }
    }
}

pub(super) struct FieldCursor {
    field_name: String,
    target: TargetKind,
    text_lob: bool,
    chunks: VecDeque<FieldChunk>,
    reader: Option<ChunkReader>,
    batch: Option<ColumnBatch>,
    exhausted: bool,
}

impl FieldCursor {
    #[inline]
    fn remaining(&self) -> usize {
        self.batch.as_ref().map_or(0, ColumnBatch::remaining)
    }

    #[inline]
    fn advance(&mut self, n: usize) {
        if let Some(batch) = self.batch.as_mut() {
            batch.advance(n);
            if batch.remaining() == 0 {
                self.batch = None;
            }
        }
    }

    /// Ensure `self.batch` holds at least one unread row, streaming the next
    /// Parquet page (for flat/sparse columns) or column chunk (for LIST columns).
    fn ensure_loaded(&mut self) -> Result<()> {
        let is_list = matches!(self.target, TargetKind::List(_));
        let is_sparse = matches!(self.target, TargetKind::SparseStruct);

        while self.remaining() == 0 && !self.exhausted {
            self.batch = None;

            if !is_list && let Some(reader) = self.reader.as_mut() {
                match reader
                    .next_page()
                    .map_err(|error| field_error(&self.field_name, error))?
                {
                    Some(page) => {
                        let max_def = reader.leaf().max_def;
                        let decoded = if is_sparse {
                            ColumnBatch::Sparse(
                                SparseBatch::from_page(page, max_def, &self.field_name)
                                    .map_err(|error| field_error(&self.field_name, error))?,
                            )
                        } else {
                            ColumnBatch::Flat(
                                FlatBatch::from_page(page, max_def, self.text_lob)
                                    .map_err(|error| field_error(&self.field_name, error))?,
                            )
                        };
                        if decoded.remaining() > 0 {
                            self.batch = Some(decoded);
                        }
                        continue;
                    }
                    None => {
                        self.reader = None;
                    }
                }
            }

            let Some(chunk) = self.chunks.pop_front() else {
                self.exhausted = true;
                break;
            };

            let mut reader = ChunkReader::open(chunk.view, chunk.leaf.clone(), chunk.meta)
                .map_err(|error| field_error(&self.field_name, error))?;
            if is_list {
                // LIST columns may span DataPage v1 boundaries within a row
                // group, so assemble per row-group chunk rather than per page.
                let data = parquet::read_chunk(&mut reader)
                    .map_err(|error| field_error(&self.field_name, error))?;
                let list =
                    ListBatch::from_column_data(data, &chunk.leaf, &self.field_name, self.text_lob)?;
                if list.remaining() > 0 {
                    self.batch = Some(ColumnBatch::List(list));
                }
            } else {
                self.reader = Some(reader);
            }
        }
        Ok(())
    }
}

fn build_column_cursor(resolved: &ResolvedSegment, column: &OutputColumn) -> ColumnCursor {
    let field_id = column.source.field_id();
    let Some(chunks) = resolved.chunks_for(field_id) else {
        return ColumnCursor::AllNull;
    };
    let field_name = match &column.source {
        ColumnSource::Field(field) => field.name.clone(),
        ColumnSource::RowId => "__row_id".to_string(),
        ColumnSource::Timestamp => "__timestamp".to_string(),
    };
    let text_lob =
        matches!(&column.source, ColumnSource::Field(field) if field.data_type == schema::T_TEXT);

    ColumnCursor::Field(Box::new(FieldCursor {
        field_name,
        target: column.target.clone(),
        text_lob,
        chunks,
        reader: None,
        batch: None,
        exhausted: false,
    }))
}

fn field_error(field_name: &str, error: duckdb_neo::Error) -> Error {
    Error::invalid_input(format!("segment field {field_name}: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::parquet::Page;
    use crate::format::tombstone::Pk;

    fn int_batch(values: Vec<i64>) -> FlatBatch {
        let num_values = values.len() as u32;
        FlatBatch::from_page(
            Page {
                num_values,
                values: Values::Int64(values),
                def_levels: None,
                rep_levels: None,
            },
            0,
            false,
        )
        .unwrap()
    }

    fn str_batch(items: &[&str]) -> FlatBatch {
        let mut data = Vec::new();
        let mut offsets = vec![0usize];
        for item in items {
            data.extend_from_slice(item.as_bytes());
            offsets.push(data.len());
        }
        FlatBatch::from_page(
            Page {
                num_values: items.len() as u32,
                values: Values::Bytes { data, offsets },
                def_levels: None,
                rep_levels: None,
            },
            0,
            false,
        )
        .unwrap()
    }

    #[test]
    fn row_is_deleted_checks_collection_partition_and_segment_scopes() {
        let mut collection_l0 = Tombstones::default();
        collection_l0.record(Pk::Int(2), 30);

        let mut p1_l0 = Tombstones::default();
        p1_l0.record(Pk::Int(1), 20);
        p1_l0.record(Pk::Int(3), 25);

        let mut segment_delta = Tombstones::default();
        segment_delta.record(Pk::Int(4), 15);

        let pks = int_batch(vec![1, 2, 3, 4, 5]);
        let tss = int_batch(vec![10, 10, 25, 10, 10]);

        // In partition p1: pk=1 killed by p1 L0, pk=2 by collection L0, pk=3 survives (25 == 25),
        // pk=4 killed by segment delta, pk=5 survives.
        assert!(row_is_deleted(&pks, &tss, 0, &collection_l0, Some(&p1_l0), &segment_delta));
        assert!(row_is_deleted(&pks, &tss, 1, &collection_l0, Some(&p1_l0), &segment_delta));
        assert!(!row_is_deleted(&pks, &tss, 2, &collection_l0, Some(&p1_l0), &segment_delta));
        assert!(row_is_deleted(&pks, &tss, 3, &collection_l0, Some(&p1_l0), &segment_delta));
        assert!(!row_is_deleted(&pks, &tss, 4, &collection_l0, Some(&p1_l0), &segment_delta));

        // In partition p2 (no partition L0): pk=1 survives despite p1's L0; collection L0 (pk=2)
        // and segment delta (pk=4) still apply.
        assert!(!row_is_deleted(&pks, &tss, 0, &collection_l0, None, &segment_delta));
        assert!(row_is_deleted(&pks, &tss, 1, &collection_l0, None, &segment_delta));
        assert!(row_is_deleted(&pks, &tss, 3, &collection_l0, None, &segment_delta));
    }

    #[test]
    fn row_is_deleted_checks_partition_scope_for_string_pks() {
        let collection_l0 = Tombstones::default();
        let mut p1_l0 = Tombstones::default();
        p1_l0.record(Pk::Str("k1".into()), 20);
        let segment_delta = Tombstones::default();

        let pks = str_batch(&["k1", "k2"]);
        let tss = int_batch(vec![10, 10]);

        assert!(row_is_deleted(&pks, &tss, 0, &collection_l0, Some(&p1_l0), &segment_delta));
        assert!(!row_is_deleted(&pks, &tss, 1, &collection_l0, Some(&p1_l0), &segment_delta));
        // Same PK in another partition without p1's L0 survives.
        assert!(!row_is_deleted(&pks, &tss, 0, &collection_l0, None, &segment_delta));
    }
}
