//! Single-pass segment insert-file opening and 4-tier `field_id` attribution.
//!
//! A segment's insert files vary across four Milvus / `milvus-backup` writer
//! generations, so `segment_meta.json`'s `fieldID` cannot be trusted blindly:
//! 1. Storage-v1 `0xfffabc` event envelope: descriptor carries the true
//!    `field_id` (`RowID` field `0` is often omitted in meta JSON).
//! 2. Storage-v2 bare Parquet: leaf schema elements carry Thrift `field_id`
//!    annotations (while meta `fieldID` stores a column-group ID or nothing).
//! 3. Storage-v3 `milvus-storage` packed Parquet: footer key-value metadata
//!    carries `group_field_id_list`.
//! 4. Legacy bare-Parquet fallback: meta-declared `fieldID` on a 1-column file.
//!
//! [`ResolvedSegment::open`] inspects each file's header/footer **once** and
//! indexes all row-group column chunks by `field_id` so upper cursors never
//! re-parse envelopes or Parquet footers.

use std::collections::{HashMap, HashSet, VecDeque};

use duckdb_neo::{Error, Result, file::FileSystem};

use crate::format::binlog::{self, BinlogKind};
use crate::format::parquet::{self, ColumnChunkMeta, SchemaLeaf};
use crate::io::FileView;

use super::meta::SegmentFile;

/// One row-group column chunk ready to be streamed by [`parquet::ChunkReader`].
#[derive(Clone)]
pub(crate) struct FieldChunk {
    pub(crate) view: FileView,
    pub(crate) leaf: SchemaLeaf,
    pub(crate) meta: ColumnChunkMeta,
}

/// All insert column chunks of one segment, indexed by Milvus `field_id`.
#[derive(Default)]
pub(crate) struct ResolvedSegment {
    chunks_by_field: HashMap<i64, Vec<FieldChunk>>,
    rows_by_field: HashMap<i64, usize>,
    fallback_rows: Option<usize>,
}

impl ResolvedSegment {
    /// Open and attribute every insert file of one segment in meta order.
    pub(crate) fn open(fs: &FileSystem<'_>, dir: &str, files: &[SegmentFile]) -> Result<Self> {
        let mut resolved = ResolvedSegment::default();
        for file in files {
            let (path, handle) = file.candidates.open(fs, dir)?;
            let view = FileView::from_file(handle)?;
            resolved.add_view(view, file.declared, &path)?;
        }
        Ok(resolved)
    }

    /// Inspect one already-opened insert file view and record its column chunks.
    pub(crate) fn add_view(
        &mut self,
        view: FileView,
        declared: Option<i64>,
        path: &str,
    ) -> Result<()> {
        match binlog::sniff(&view)? {
            BinlogKind::Envelope => {
                let envelope = binlog::parse_envelope(&view)?;
                if let Some(declared) = declared
                    && declared != envelope.field_id
                {
                    return Err(Error::invalid_input(format!(
                        "binlog {path} carries field {} but the meta assigns it to \
                         field {declared}",
                        envelope.field_id
                    )));
                }
                let mut file_rows = 0usize;
                let chunks = self.chunks_by_field.entry(envelope.field_id).or_default();
                for index in 0..envelope.events.len() {
                    let payload = envelope.event_payload(&view, index)?;
                    let meta = parquet::read_footer(&payload)?;
                    let leaf = meta.leaves.first().ok_or_else(|| {
                        Error::invalid_input(format!(
                            "binlog {path} parquet payload has no columns"
                        ))
                    })?;
                    for group in &meta.row_groups {
                        file_rows = add_group_rows(file_rows, group.num_rows, path)?;
                        chunks.push(FieldChunk {
                            view: payload.clone(),
                            leaf: leaf.clone(),
                            meta: group.columns[0].clone(),
                        });
                    }
                }
                let total = self.rows_by_field.entry(envelope.field_id).or_insert(0);
                *total = total.checked_add(file_rows).ok_or_else(|| {
                    Error::invalid_input(format!("binlog {path} row count overflows usize"))
                })?;
            }
            BinlogKind::BareParquet => {
                let meta = parquet::read_footer(&view)?;
                let mut file_rows = 0usize;
                for group in &meta.row_groups {
                    file_rows = add_group_rows(file_rows, group.num_rows, path)?;
                }
                self.fallback_rows =
                    Some(self.fallback_rows.map_or(file_rows, |prev| prev.max(file_rows)));

                let attributed = attribute_bare_leaves(&meta, declared);
                for (field_id, leaf_index) in attributed {
                    let chunks = self.chunks_by_field.entry(field_id).or_default();
                    for group in &meta.row_groups {
                        chunks.push(FieldChunk {
                            view: view.clone(),
                            leaf: meta.leaves[leaf_index].clone(),
                            meta: group.columns[leaf_index].clone(),
                        });
                    }
                    let total = self.rows_by_field.entry(field_id).or_insert(0);
                    *total = total.checked_add(file_rows).ok_or_else(|| {
                        Error::invalid_input(format!("parquet {path} row count overflows usize"))
                    })?;
                }
            }
        }
        Ok(())
    }

    /// Clone the ordered chunk queue serving `field_id`, or `None` if absent
    /// from this segment (schema evolution).
    pub(crate) fn chunks_for(&self, field_id: i64) -> Option<VecDeque<FieldChunk>> {
        self.chunks_by_field
            .get(&field_id)
            .filter(|chunks| !chunks.is_empty())
            .map(|chunks| chunks.iter().cloned().collect())
    }

    /// Authoritative row count derived from the segment's Parquet footers.
    pub(crate) fn num_rows(&self) -> usize {
        self.rows_by_field
            .values()
            .copied()
            .next()
            .or(self.fallback_rows)
            .unwrap_or(0)
    }
}

fn add_group_rows(acc: usize, group_rows: u64, path: &str) -> Result<usize> {
    let rows = usize::try_from(group_rows)
        .map_err(|_| Error::invalid_input(format!("{path} row count overflows usize")))?;
    acc.checked_add(rows)
        .ok_or_else(|| Error::invalid_input(format!("{path} row count overflows usize")))
}

/// Resolve `(field_id, leaf_index)` pairs for a bare Parquet file across tiers 2–4.
fn attribute_bare_leaves(
    meta: &parquet::ParquetMeta,
    declared: Option<i64>,
) -> Vec<(i64, usize)> {
    // Tier 2: Thrift schema field_id annotations (first leaf wins for nested types).
    if meta.leaves.iter().any(|leaf| leaf.field_id.is_some()) {
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for (leaf_index, leaf) in meta.leaves.iter().enumerate() {
            if let Some(field_id) = leaf.field_id
                && seen.insert(field_id)
            {
                out.push((field_id, leaf_index));
            }
        }
        return out;
    }

    // Tier 3: milvus-storage footer key-value `group_field_id_list`.
    if let Some(kv_ids) = parquet::group_field_ids(&meta.key_value, meta.leaves.len()) {
        return kv_ids
            .into_iter()
            .enumerate()
            .map(|(leaf_index, field_id)| (field_id, leaf_index))
            .collect();
    }

    // Tier 4: legacy bare-parquet writer without annotations on a single-column file.
    if let Some(field_id) = declared
        && !meta.leaves.is_empty()
    {
        return vec![(field_id, 0)];
    }

    Vec::new()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::io::BlockSource;

    fn testdata_view(name: &str) -> FileView {
        let path = format!("{}/testdata/{name}", env!("CARGO_MANIFEST_DIR"));
        let bytes = Arc::new(std::fs::read(path).expect("testdata"));
        let len = bytes.len() as u64;
        FileView::new(Arc::new(BlockSource::Mem(bytes)), 0, len)
    }

    #[test]
    fn resolves_v1_envelope_and_detects_declared_mismatch() {
        let view = testdata_view("insert_field100_pk.envelope");
        let mut seg = ResolvedSegment::default();
        // Unattributed in meta (None) resolves via envelope descriptor (field 100).
        seg.add_view(view.clone(), None, "pk.envelope").unwrap();
        assert!(seg.chunks_for(100).is_some());
        assert!(seg.chunks_for(999).is_none());
        assert!(seg.num_rows() > 0);

        // Conflicting meta declaration is rejected.
        let mut bad = ResolvedSegment::default();
        assert!(bad.add_view(view, Some(101), "pk.envelope").is_err());
    }

    #[test]
    fn resolves_v2_bare_parquet_multi_column_group() {
        let view = testdata_view("storage_v2_group0.parquet");
        let mut seg = ResolvedSegment::default();
        // Meta carries group id 0 as `declared`, but Thrift field_ids win.
        seg.add_view(view, Some(0), "group0.parquet").unwrap();
        assert!(seg.chunks_for(0).is_some());
        assert!(seg.chunks_for(1).is_some());
        assert!(seg.chunks_for(100).is_some());
        assert!(seg.num_rows() > 0);
    }
}
