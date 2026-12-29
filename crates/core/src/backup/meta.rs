//! Shared milvus-backup metadata models, readers, and segment/snapshot
//! attribution across `milvus_backups`, `milvus_backup_collections`, and
//! `milvus_backup_scan`.
//!
//! Backup layout: `{root}/{name}/meta/{backup,collection,partition,segment}_meta.json`,
//! each level file wrapping its entries as `{"infos": [...]}`. `full_meta.json`
//! is consulted only when a binlog backup omits `l0_segments` from
//! `collection_meta.json` (Milvus 2.6-era writers). Snapshot backups carry no
//! partition or segment level files; their per-collection metadata JSON lives
//! in the exported bundle (`snapshot::count_bundle`).

use std::collections::HashMap;

use serde::{Deserialize, de::IgnoredAny};

use duckdb_neo::{Error, Result, file::FileSystem};

use crate::io::{parse_json, read_optional, read_required};

pub(crate) use super::paths::CandidatePaths;
use super::paths::backup_log_paths;
use super::snapshot::{self, SnapshotBackupInfo};

// --- JSON shapes ------------------------------------------------------------

/// Wrapper layout of the per-level meta files (`{"infos": [...]}`).
#[derive(Deserialize)]
pub(crate) struct LevelFile<T> {
    pub(crate) infos: Option<Vec<T>>,
}

#[derive(Deserialize)]
pub(crate) struct BackupMeta {
    pub(crate) id: Option<String>,
    pub(crate) name: Option<String>,
    pub(crate) format: Option<String>,
    pub(crate) backup_timestamp: Option<u64>,
    pub(crate) size: Option<i64>,
    pub(crate) milvus_version: Option<String>,
    /// Milliseconds since epoch; deprecated in the proto but written by older tools.
    pub(crate) start_time: Option<i64>,
    pub(crate) rbac_meta: Option<RbacMeta>,
    pub(crate) database_backups: Option<Vec<DatabaseBackup>>,
}

impl BackupMeta {
    /// Empty or absent `format` denotes the binlog format per `backup.proto`.
    pub(crate) fn is_snapshot(&self) -> bool {
        self.format.as_deref() == Some("snapshot")
    }

    pub(crate) fn format_name(&self) -> &str {
        match self.format.as_deref() {
            Some(f) if !f.is_empty() => f,
            _ => "binlog",
        }
    }

    /// Absent `rbac_meta` (older backups) is unknown (`None`), not `false`.
    pub(crate) fn has_rbac(&self) -> Option<bool> {
        self.rbac_meta.as_ref().map(|rbac| {
            !(rbac.users.is_empty()
                && rbac.roles.is_empty()
                && rbac.grants.is_empty()
                && rbac.privilege_groups.is_empty())
        })
    }
}

#[derive(Deserialize)]
pub(crate) struct DatabaseBackup {
    pub(crate) db_name: Option<String>,
}

#[derive(Deserialize)]
pub(crate) struct RbacMeta {
    #[serde(default)]
    users: Vec<IgnoredAny>,
    #[serde(default)]
    roles: Vec<IgnoredAny>,
    #[serde(default)]
    grants: Vec<IgnoredAny>,
    #[serde(default)]
    privilege_groups: Vec<IgnoredAny>,
}

#[derive(Deserialize)]
pub(crate) struct CollectionMeta {
    pub(crate) collection_id: Option<i64>,
    pub(crate) db_name: Option<String>,
    pub(crate) collection_name: Option<String>,
    pub(crate) schema: Option<SchemaMeta>,
    pub(crate) shards_num: Option<i64>,
    pub(crate) consistency_level: Option<i64>,
    pub(crate) size: Option<i64>,
    pub(crate) has_index: Option<bool>,
    pub(crate) index_infos: Option<Vec<IndexMeta>>,
    pub(crate) backup_timestamp: Option<u64>,
    pub(crate) backup_physical_timestamp: Option<u64>,
    pub(crate) aliases: Option<Vec<String>>,
    /// Collection-level L0 delta segments (`collection_meta.json` or merged from `full_meta.json`).
    pub(crate) l0_segments: Option<Vec<SegmentMeta>>,
    #[serde(default)]
    pub(crate) snapshot_backup: Option<SnapshotBackupInfo>,
}

impl CollectionMeta {
    pub(crate) fn qualified_name(&self) -> Option<String> {
        let name = self.collection_name.as_deref()?;
        match self.db_name.as_deref() {
            Some(db) if !db.is_empty() => Some(format!("{db}.{name}")),
            _ => Some(name.to_string()),
        }
    }

    pub(crate) fn matches_name(&self, arg: &str) -> bool {
        if self.collection_name.as_deref() == Some(arg) {
            return true;
        }
        match (self.db_name.as_deref(), self.collection_name.as_deref()) {
            (Some(db), Some(name)) if !db.is_empty() => arg
                .strip_prefix(db)
                .and_then(|rest| rest.strip_prefix('.'))
                .is_some_and(|rest| rest == name),
            _ => false,
        }
    }

    pub(crate) fn has_l0_segments(&self) -> bool {
        self.l0_segments.as_ref().is_some_and(|l0| !l0.is_empty())
    }
}

#[derive(Deserialize)]
pub(crate) struct SchemaMeta {
    pub(crate) fields: Option<Vec<FieldMeta>>,
}

#[derive(Deserialize)]
pub(crate) struct FieldMeta {
    pub(crate) name: Option<String>,
    #[serde(alias = "fieldID")]
    pub(crate) field_id: Option<i64>,
    pub(crate) is_primary_key: Option<bool>,
    pub(crate) data_type: Option<i64>,
    pub(crate) element_type: Option<i64>,
    pub(crate) type_params: Option<Vec<KeyValuePair>>,
    #[serde(alias = "autoID", alias = "autoId")]
    pub(crate) auto_id: Option<bool>,
    pub(crate) is_dynamic: Option<bool>,
}

impl FieldMeta {
    pub(crate) fn dim(&self) -> Option<i64> {
        self.type_params
            .as_deref()?
            .iter()
            .filter(|kv| kv.key.as_deref() == Some("dim"))
            .find_map(|kv| kv.value.as_deref()?.parse::<i64>().ok())
    }
}

#[derive(Deserialize)]
pub(crate) struct KeyValuePair {
    pub(crate) key: Option<String>,
    pub(crate) value: Option<String>,
}

#[derive(Deserialize)]
pub(crate) struct IndexMeta {
    pub(crate) index_name: Option<String>,
    pub(crate) index_type: Option<String>,
    pub(crate) field_name: Option<String>,
}

#[derive(Deserialize)]
pub(crate) struct PartitionMeta {
    pub(crate) partition_id: Option<i64>,
    pub(crate) partition_name: Option<String>,
    pub(crate) collection_id: Option<i64>,
}

#[derive(Clone, Deserialize)]
pub(crate) struct SegmentMeta {
    pub(crate) segment_id: Option<i64>,
    pub(crate) collection_id: Option<i64>,
    pub(crate) partition_id: Option<i64>,
    pub(crate) num_of_rows: Option<i64>,
    #[serde(default)]
    pub(crate) binlogs: Vec<FieldBinlog>,
    /// Empty segments still carry `[{}]` stubs; [`Self::has_deltalogs`] ignores them.
    #[serde(default)]
    pub(crate) deltalogs: Vec<FieldBinlog>,
    pub(crate) is_l0: Option<bool>,
    pub(crate) group_id: Option<i64>,
}

impl SegmentMeta {
    pub(crate) fn has_insert_logs(&self) -> bool {
        self.binlogs
            .iter()
            .any(|field| field.binlogs.iter().any(|entry| entry.log_path.is_some()))
    }

    pub(crate) fn has_deltalogs(&self) -> bool {
        self.deltalogs.iter().any(|delta| !delta.binlogs.is_empty())
    }
}

#[derive(Clone, Deserialize)]
pub(crate) struct FieldBinlog {
    #[serde(alias = "fieldID")]
    pub(crate) field_id: Option<i64>,
    #[serde(default)]
    pub(crate) binlogs: Vec<BinlogRef>,
}

#[derive(Clone, Deserialize)]
pub(crate) struct BinlogRef {
    pub(crate) log_path: Option<String>,
}

#[derive(Deserialize)]
struct FullMeta {
    #[serde(default)]
    collection_backups: Vec<FullMetaCollection>,
}

#[derive(Deserialize)]
struct FullMetaCollection {
    collection_id: Option<i64>,
    #[serde(default)]
    l0_segments: Vec<SegmentMeta>,
}

// --- meta JSON readers ------------------------------------------------------

pub(crate) fn read_infos<T: serde::de::DeserializeOwned>(
    fs: &FileSystem,
    dir: &str,
    level: &str,
) -> Result<Option<Vec<T>>> {
    let path = format!("{dir}/meta/{level}.json");
    read_optional(fs, &path)?
        .map(|bytes| {
            parse_json(&bytes, &path).map(|level: LevelFile<T>| level.infos.unwrap_or_default())
        })
        .transpose()
}

/// Read `meta/backup_meta.json`. When `overload_hint` is supplied (direct-backup
/// functions), a missing file produces an actionable "backup not found" error.
pub(crate) fn read_backup_meta(
    fs: &FileSystem,
    dir: &str,
    overload_hint: Option<&str>,
) -> Result<BackupMeta> {
    let path = format!("{dir}/meta/backup_meta.json");
    if let Some(hint) = overload_hint
        && !fs.exists(&path)?
    {
        return Err(Error::invalid_input(format!(
            "backup not found: {dir}; expected a backup directory containing \
             meta/backup_meta.json, or use {hint}"
        )));
    }
    parse_json(&read_required(fs, &path)?, &path)
}

/// Read `collection_meta.json` (erroring when missing) and merge
/// collection-level L0 segments from `full_meta.json` when a binlog writer
/// omitted them from `collection_meta.json`.
pub(crate) fn read_collections(
    fs: &FileSystem,
    dir: &str,
    is_snapshot: bool,
) -> Result<Vec<CollectionMeta>> {
    read_collections_optional(fs, dir, is_snapshot)?.ok_or_else(|| {
        Error::invalid_input(format!("file not found: {dir}/meta/collection_meta.json"))
    })
}

/// Same as [`read_collections`], returning `Ok(None)` when
/// `collection_meta.json` is absent.
pub(crate) fn read_collections_optional(
    fs: &FileSystem,
    dir: &str,
    is_snapshot: bool,
) -> Result<Option<Vec<CollectionMeta>>> {
    let Some(mut colls) = read_infos::<CollectionMeta>(fs, dir, "collection_meta")? else {
        return Ok(None);
    };
    if !is_snapshot
        && colls
            .iter()
            .any(|coll| coll.l0_segments.is_none() && coll.collection_id.is_some())
    {
        let mut l0_by_collection = read_full_meta_l0(fs, dir)?;
        for coll in &mut colls {
            if coll.l0_segments.is_none()
                && let Some(id) = coll.collection_id
            {
                coll.l0_segments = l0_by_collection.remove(&id);
            }
        }
    }
    Ok(Some(colls))
}

fn read_full_meta_l0(fs: &FileSystem, dir: &str) -> Result<HashMap<i64, Vec<SegmentMeta>>> {
    let path = format!("{dir}/meta/full_meta.json");
    let Some(bytes) = read_optional(fs, &path)? else {
        return Ok(HashMap::new());
    };
    let full: FullMeta = parse_json(&bytes, &path)?;
    let mut out: HashMap<i64, Vec<SegmentMeta>> = HashMap::new();
    for coll in full.collection_backups {
        if let Some(id) = coll.collection_id
            && !coll.l0_segments.is_empty()
        {
            out.entry(id).or_default().extend(coll.l0_segments);
        }
    }
    Ok(out)
}

pub(crate) fn resolve_collection<'a>(
    colls: &'a [CollectionMeta],
    collection_arg: &str,
) -> Result<&'a CollectionMeta> {
    let matches: Vec<&CollectionMeta> = colls
        .iter()
        .filter(|entry| entry.matches_name(collection_arg))
        .collect();
    match matches.len() {
        0 => {
            let available = colls
                .iter()
                .filter_map(CollectionMeta::qualified_name)
                .collect::<Vec<_>>()
                .join(", ");
            Err(Error::invalid_input(format!(
                "collection {collection_arg:?} not found in backup (available: {available})"
            )))
        }
        1 => Ok(matches[0]),
        _ => {
            let names = matches
                .iter()
                .filter_map(|entry| entry.qualified_name())
                .collect::<Vec<_>>()
                .join(", ");
            Err(Error::invalid_input(format!(
                "collection name {collection_arg:?} is ambiguous across databases; qualify \
                 it as db.collection (matches: {names})"
            )))
        }
    }
}

// --- attribution & summary stats --------------------------------------------

/// Per-collection counts and flags; `None` means unknown/unattributable.
pub(crate) struct CollectionStats {
    pub(crate) partition_count: Option<i64>,
    pub(crate) segment_count: Option<i64>,
    pub(crate) num_rows_inserted: Option<i64>,
    pub(crate) has_delete_logs: Option<bool>,
    pub(crate) partition_names: Option<Vec<String>>,
}

impl CollectionStats {
    /// Derive per-collection counts for a snapshot-format collection from its
    /// bundle metadata JSON (`snapshots/<coll>/metadata/<snap>.json`), without
    /// opening per-segment Avro manifests. Missing or unreadable bundles stay
    /// `None` rather than fabricating zeros.
    pub(crate) fn from_snapshot(fs: &FileSystem, dir: &str, coll: &CollectionMeta) -> Self {
        let counts = coll
            .snapshot_backup
            .as_ref()
            .and_then(|sb| snapshot::count_bundle(fs, dir, sb).ok());
        match counts {
            Some(counts) => {
                let empty = counts.segment_count == 0;
                let has_delete_logs = if coll.has_l0_segments() {
                    Some(true)
                } else if empty {
                    Some(false)
                } else {
                    None
                };
                CollectionStats {
                    partition_count: counts.partition_count,
                    segment_count: Some(counts.segment_count),
                    num_rows_inserted: empty.then_some(0),
                    has_delete_logs,
                    partition_names: counts.partition_names,
                }
            }
            None => CollectionStats {
                partition_count: None,
                segment_count: None,
                num_rows_inserted: None,
                has_delete_logs: coll.has_l0_segments().then_some(true),
                partition_names: None,
            },
        }
    }
}

/// Backup-wide counts and flags for `milvus_backups`.
pub(crate) struct BackupStats {
    pub(crate) partition_count: Option<i64>,
    pub(crate) segment_count: Option<i64>,
    pub(crate) num_rows_inserted: Option<i64>,
    pub(crate) has_delete_logs: Option<bool>,
}

impl BackupStats {
    /// Aggregate snapshot bundle metadata counts across every collection in the backup.
    pub(crate) fn from_snapshot(
        fs: &FileSystem,
        dir: &str,
        colls: Option<&[CollectionMeta]>,
    ) -> Self {
        let Some(colls) = colls else {
            return BackupStats {
                partition_count: None,
                segment_count: None,
                num_rows_inserted: None,
                has_delete_logs: None,
            };
        };
        let per_coll: Vec<CollectionStats> = colls
            .iter()
            .map(|coll| CollectionStats::from_snapshot(fs, dir, coll))
            .collect();
        let partition_count = per_coll.iter().map(|s| s.partition_count).sum();
        let segment_count = per_coll.iter().map(|s| s.segment_count).sum();
        let num_rows_inserted = per_coll.iter().map(|s| s.num_rows_inserted).sum();
        let has_delete_logs = if per_coll.iter().any(|s| s.has_delete_logs == Some(true)) {
            Some(true)
        } else if per_coll.iter().all(|s| s.has_delete_logs == Some(false)) {
            Some(false)
        } else {
            None
        };
        BackupStats {
            partition_count,
            segment_count,
            num_rows_inserted,
            has_delete_logs,
        }
    }
}

/// Loaded `partition_meta.json` + `segment_meta.json` with segment-to-collection
/// ownership resolution (direct `collection_id`, falling back to `partition_id`).
pub(crate) struct LevelAttribution {
    partitions: Option<Vec<PartitionMeta>>,
    segments: Option<Vec<SegmentMeta>>,
    partition_owner: HashMap<i64, i64>,
    partitions_complete: bool,
    segments_complete: bool,
}

impl LevelAttribution {
    pub(crate) fn load(fs: &FileSystem, dir: &str) -> Result<Self> {
        let partitions: Option<Vec<PartitionMeta>> = read_infos(fs, dir, "partition_meta")?;
        let segments: Option<Vec<SegmentMeta>> = read_infos(fs, dir, "segment_meta")?;
        let partition_owner: HashMap<i64, i64> = partitions
            .iter()
            .flatten()
            .filter_map(|p| Some((p.partition_id?, p.collection_id?)))
            .collect();
        let partitions_complete = partitions
            .as_ref()
            .is_some_and(|ps| ps.iter().all(|p| p.collection_id.is_some()));
        let segments_complete = segments.as_ref().is_some_and(|ss| {
            ss.iter().all(|s| {
                s.collection_id
                    .or_else(|| partition_owner.get(&s.partition_id?).copied())
                    .is_some()
            })
        });
        Ok(LevelAttribution {
            partitions,
            segments,
            partition_owner,
            partitions_complete,
            segments_complete,
        })
    }

    pub(crate) fn segment_owner(&self, segment: &SegmentMeta) -> Option<i64> {
        segment
            .collection_id
            .or_else(|| self.partition_owner.get(&segment.partition_id?).copied())
    }

    pub(crate) fn owned_segments(&self, collection_id: i64) -> impl Iterator<Item = &SegmentMeta> {
        self.segments
            .iter()
            .flatten()
            .filter(move |segment| self.segment_owner(segment) == Some(collection_id))
    }

    /// Derive per-collection stats for a binlog-format collection. Unattributed
    /// entries in the level files could belong to any collection, so incomplete
    /// linkage yields `None` rather than a lower bound.
    pub(crate) fn collection_stats(&self, coll: &CollectionMeta) -> CollectionStats {
        let (partition_count, partition_names) = match coll.collection_id {
            Some(id) if self.partitions_complete => {
                let owned: Vec<&PartitionMeta> = self
                    .partitions
                    .iter()
                    .flatten()
                    .filter(|p| p.collection_id == Some(id))
                    .collect();
                let names = owned
                    .iter()
                    .filter_map(|p| p.partition_name.clone())
                    .collect();
                (Some(owned.len() as i64), Some(names))
            }
            _ => (None, None),
        };

        let owned_segments: Option<Vec<&SegmentMeta>> = match coll.collection_id {
            Some(id) if self.segments_complete => Some(self.owned_segments(id).collect()),
            _ => None,
        };
        let segment_count = owned_segments.as_ref().map(|segs| segs.len() as i64);
        let num_rows_inserted = owned_segments
            .as_ref()
            .map(|segs| segs.iter().map(|s| s.num_of_rows.unwrap_or(0)).sum());
        let has_delete_logs = if coll.has_l0_segments() {
            Some(true)
        } else {
            owned_segments
                .as_ref()
                .map(|segs| segs.iter().copied().any(SegmentMeta::has_deltalogs))
        };

        CollectionStats {
            partition_count,
            segment_count,
            num_rows_inserted,
            has_delete_logs,
            partition_names,
        }
    }

    /// Derive backup-wide stats for a binlog-format backup (does not require
    /// per-collection linkage on old backups since the level files cover the
    /// whole backup).
    pub(crate) fn backup_stats(&self, colls: Option<&[CollectionMeta]>) -> BackupStats {
        let partition_count = self.partitions.as_ref().map(|ps| ps.len() as i64);
        let segment_count = self.segments.as_ref().map(|ss| ss.len() as i64);
        let num_rows_inserted = self
            .segments
            .as_ref()
            .map(|ss| ss.iter().map(|s| s.num_of_rows.unwrap_or(0)).sum());
        let has_l0 = colls.is_some_and(|cs| cs.iter().any(CollectionMeta::has_l0_segments));
        let has_delete_logs = if has_l0 {
            Some(true)
        } else {
            self.segments
                .as_ref()
                .map(|ss| ss.iter().any(SegmentMeta::has_deltalogs))
        };
        BackupStats {
            partition_count,
            segment_count,
            num_rows_inserted,
            has_delete_logs,
        }
    }
}

// --- unified collection data discovery --------------------------------------

/// Lightweight bind-time handle capturing everything needed to load a
/// collection's data segments and L0 deltalogs later in `init_global_state`
/// without doing manifest or segment-meta I/O during `bind` (`EXPLAIN` /
/// `DESCRIBE`).
pub(crate) enum DataSource {
    Snapshot {
        snapshot_backup: SnapshotBackupInfo,
    },
    Binlog {
        collection_id: i64,
        l0_segments: Vec<SegmentMeta>,
    },
}

impl DataSource {
    pub(crate) fn from_collection(
        is_snapshot: bool,
        collection_arg: &str,
        target: &CollectionMeta,
    ) -> Result<Self> {
        let collection_id = target.collection_id.ok_or_else(|| {
            Error::invalid_input(format!(
                "collection {collection_arg} has no collection id in the meta; segment data \
                 cannot be attributed (backup too old for milvus_backup_scan)"
            ))
        })?;
        if is_snapshot {
            let snapshot_backup = target
                .snapshot_backup
                .clone()
                .ok_or_else(|| {
                    Error::invalid_input(format!(
                        "collection {collection_arg} is in a snapshot-format backup but records no \
                         snapshot bundle path; the backup was written by an older milvus-backup"
                    ))
                })?;
            Ok(DataSource::Snapshot { snapshot_backup })
        } else {
            Ok(DataSource::Binlog {
                collection_id,
                l0_segments: target.l0_segments.clone().unwrap_or_default(),
            })
        }
    }
}

/// One data segment's insert files and segment-local deltalogs, ready for
/// parallel claiming by the scan operator. L0 segments are tombstone sources
/// (collection-wide or partition-scoped), not data segments.
pub(crate) struct DataSegment {
    pub(crate) segment_id: i64,
    pub(crate) partition_id: Option<i64>,
    /// Every insert-log file of the segment, in meta order. Milvus 2.6+
    /// writes column-group ids (or nothing) into the meta's `fieldID`, so the
    /// true field mapping is discovered by opening each file when building the
    /// segment cursor (envelope descriptor / parquet field ids); `declared` is
    /// only a fallback for footers without field-id annotations.
    pub(crate) files: Vec<SegmentFile>,
    /// Backup-relative candidate path lists for deltalogs belonging strictly
    /// to this segment (loaded lazily when a worker claims this segment).
    pub(crate) deltalogs: Vec<CandidatePaths>,
}

pub(crate) struct SegmentFile {
    pub(crate) candidates: CandidatePaths,
    /// `fieldID` the meta attributes this file to, when present.
    pub(crate) declared: Option<i64>,
}

/// Discovered data segments, L0 deltalog candidate lists (collection-wide and
/// per-partition), and row-count upper bound for one collection across either
/// backup format.
pub(crate) struct CollectionData {
    pub(crate) segments: Vec<DataSegment>,
    /// Collection-wide L0 (and insert-less segment) deltalogs
    /// (`partition_id <= 0` or absent) that apply to every data segment in the
    /// collection.
    pub(crate) l0_deltalogs: Vec<CandidatePaths>,
    /// Partition-scoped L0 (and insert-less segment) deltalogs keyed by
    /// `partition_id > 0`, applied only to segments in that partition.
    pub(crate) partition_l0_deltalogs: HashMap<i64, Vec<CandidatePaths>>,
    pub(crate) estimated_rows: u64,
}

impl CollectionData {
    pub(crate) fn has_deletes(&self) -> bool {
        !self.l0_deltalogs.is_empty()
            || self
                .partition_l0_deltalogs
                .values()
                .any(|logs| !logs.is_empty())
            || self
                .segments
                .iter()
                .any(|segment| !segment.deltalogs.is_empty())
    }

    pub(crate) fn load(fs: &FileSystem<'_>, dir: &str, source: &DataSource) -> Result<Self> {
        match source {
            DataSource::Snapshot { snapshot_backup } => {
                let bundle = snapshot::load_bundle(fs, dir, snapshot_backup)?;
                let snapshot = snapshot::collect_data(fs, dir, &bundle)?;
                let segments = snapshot
                    .segments
                    .into_iter()
                    .map(|seg| DataSegment {
                        segment_id: seg.segment_id,
                        partition_id: seg.partition_id,
                        files: seg
                            .files
                            .into_iter()
                            .map(|file| SegmentFile {
                                candidates: CandidatePaths::exact(file.path),
                                declared: file.declared_field_id,
                            })
                            .collect(),
                        deltalogs: seg
                            .deltalogs
                            .into_iter()
                            .map(CandidatePaths::exact)
                            .collect(),
                    })
                    .collect();
                let l0_deltalogs = snapshot
                    .l0_deltalogs
                    .into_iter()
                    .map(CandidatePaths::exact)
                    .collect();
                let partition_l0_deltalogs = snapshot
                    .partition_l0_deltalogs
                    .into_iter()
                    .map(|(partition_id, paths)| {
                        (
                            partition_id,
                            paths.into_iter().map(CandidatePaths::exact).collect(),
                        )
                    })
                    .collect();
                Ok(CollectionData {
                    segments,
                    l0_deltalogs,
                    partition_l0_deltalogs,
                    estimated_rows: snapshot.estimated_rows,
                })
            }
            DataSource::Binlog {
                collection_id,
                l0_segments,
            } => {
                let levels = LevelAttribution::load(fs, dir)?;
                build_binlog_collection_data(levels.owned_segments(*collection_id), l0_segments)
            }
        }
    }
}

fn build_binlog_collection_data<'a>(
    owned_segments: impl IntoIterator<Item = &'a SegmentMeta>,
    l0_segments: &[SegmentMeta],
) -> Result<CollectionData> {
    let mut segments = Vec::new();
    let mut l0_deltalogs: Vec<CandidatePaths> = Vec::new();
    let mut partition_l0_deltalogs: HashMap<i64, Vec<CandidatePaths>> = HashMap::new();
    let mut estimated_rows = 0u64;
    for segment in owned_segments {
        if segment.is_l0.unwrap_or(false) || !segment.has_insert_logs() {
            collect_scoped_l0_deltas(segment, &mut l0_deltalogs, &mut partition_l0_deltalogs);
            continue;
        }
        let mut files: Vec<SegmentFile> = Vec::new();
        for field_log in &segment.binlogs {
            for binlog_entry in &field_log.binlogs {
                let Some(log_path) = &binlog_entry.log_path else { continue };
                let candidates =
                    backup_log_paths(log_path, segment.group_id, segment.partition_id)?;
                files.push(SegmentFile {
                    candidates,
                    declared: field_log.field_id,
                });
            }
        }
        let mut seg_deltas = Vec::new();
        collect_delta_candidates(segment, &mut seg_deltas);
        estimated_rows += segment.num_of_rows.unwrap_or(0).max(0) as u64;
        segments.push(DataSegment {
            segment_id: segment.segment_id.unwrap_or(-1),
            partition_id: segment.partition_id,
            files,
            deltalogs: seg_deltas,
        });
    }
    for l0 in l0_segments {
        collect_scoped_l0_deltas(l0, &mut l0_deltalogs, &mut partition_l0_deltalogs);
    }
    segments.sort_by_key(|segment| segment.segment_id);
    Ok(CollectionData {
        segments,
        l0_deltalogs,
        partition_l0_deltalogs,
        estimated_rows,
    })
}

fn collect_scoped_l0_deltas(
    segment: &SegmentMeta,
    collection_l0: &mut Vec<CandidatePaths>,
    partition_l0: &mut HashMap<i64, Vec<CandidatePaths>>,
) {
    if !segment.has_deltalogs() {
        return;
    }
    match segment.partition_id {
        Some(partition_id) if partition_id > 0 => {
            let entry = partition_l0.entry(partition_id).or_default();
            collect_delta_candidates(segment, entry);
            if entry.is_empty() {
                partition_l0.remove(&partition_id);
            }
        }
        _ => collect_delta_candidates(segment, collection_l0),
    }
}

fn collect_delta_candidates(segment: &SegmentMeta, out: &mut Vec<CandidatePaths>) {
    for field_log in &segment.deltalogs {
        for binlog_entry in &field_log.binlogs {
            let Some(log_path) = &binlog_entry.log_path else { continue };
            if let Ok(candidates) =
                backup_log_paths(log_path, segment.group_id, segment.partition_id)
                && !out.iter().any(|existing| existing.primary() == candidates.primary())
            {
                out.push(candidates);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn delta_logs(paths: &[&str]) -> Vec<FieldBinlog> {
        vec![FieldBinlog {
            field_id: Some(100),
            binlogs: paths
                .iter()
                .map(|path| BinlogRef {
                    log_path: Some((*path).to_string()),
                })
                .collect(),
        }]
    }

    fn insert_logs(paths: &[&str]) -> Vec<FieldBinlog> {
        vec![FieldBinlog {
            field_id: Some(100),
            binlogs: paths
                .iter()
                .map(|path| BinlogRef {
                    log_path: Some((*path).to_string()),
                })
                .collect(),
        }]
    }

    fn segment(
        segment_id: i64,
        partition_id: Option<i64>,
        is_l0: Option<bool>,
        binlogs: Vec<FieldBinlog>,
        deltalogs: Vec<FieldBinlog>,
    ) -> SegmentMeta {
        SegmentMeta {
            segment_id: Some(segment_id),
            collection_id: Some(1),
            partition_id,
            num_of_rows: Some(10),
            binlogs,
            deltalogs,
            is_l0,
            group_id: Some(segment_id),
        }
    }

    #[test]
    fn binlog_l0_deltalogs_are_split_by_partition_scope() {
        let owned = [
            // Data segments in partitions 10 and 20.
            segment(
                101,
                Some(10),
                Some(false),
                insert_logs(&["files/insert_log/1/10/101/100/1"]),
                vec![],
            ),
            segment(
                102,
                Some(20),
                Some(false),
                insert_logs(&["files/insert_log/1/20/102/100/2"]),
                vec![],
            ),
            // Partition-scoped L0 in segment_meta.json (partition_id = 10).
            segment(
                901,
                Some(10),
                Some(true),
                vec![],
                delta_logs(&["files/delta_log/1/10/901/1"]),
            ),
            // Insert-less segment in partition 20 also scopes to partition 20.
            segment(
                902,
                Some(20),
                None,
                vec![],
                delta_logs(&["files/delta_log/1/20/902/2"]),
            ),
            // Collection-wide L0 in segment_meta.json (partition_id = -1) and absent partition_id.
            segment(
                903,
                Some(-1),
                Some(true),
                vec![],
                delta_logs(&["files/delta_log/1/-1/903/3"]),
            ),
            segment(
                904,
                None,
                Some(true),
                vec![],
                delta_logs(&["files/delta_log/1/-1/904/4"]),
            ),
            // Empty partition-scoped L0 should not leave an empty bucket.
            segment(905, Some(30), Some(true), vec![], vec![]),
        ];
        // collection_meta.json l0_segments: one collection-wide and one duplicate partition-scoped.
        let l0_segments = vec![
            segment(
                906,
                Some(-1),
                Some(true),
                vec![],
                delta_logs(&["files/delta_log/1/-1/906/6"]),
            ),
            segment(
                901,
                Some(10),
                Some(true),
                vec![],
                delta_logs(&["files/delta_log/1/10/901/1"]),
            ),
        ];

        let data = build_binlog_collection_data(owned.iter(), &l0_segments).unwrap();
        assert_eq!(data.segments.len(), 2);
        assert_eq!(data.segments[0].segment_id, 101);
        assert_eq!(data.segments[0].partition_id, Some(10));
        assert_eq!(data.segments[1].segment_id, 102);
        assert_eq!(data.segments[1].partition_id, Some(20));

        // Collection-wide L0 gets 903, 904, and 906.
        assert_eq!(data.l0_deltalogs.len(), 3);
        // Partition-scoped L0 gets partition 10 (deduplicated) and partition 20, not 30.
        assert_eq!(data.partition_l0_deltalogs.len(), 2);
        assert_eq!(data.partition_l0_deltalogs[&10].len(), 1);
        assert_eq!(data.partition_l0_deltalogs[&20].len(), 1);
        assert!(!data.partition_l0_deltalogs.contains_key(&30));
        assert!(data.has_deletes());
    }

    #[test]
    fn has_deletes_recognizes_partition_only_l0() {
        let owned = [
            segment(
                101,
                Some(10),
                Some(false),
                insert_logs(&["files/insert_log/1/10/101/100/1"]),
                vec![],
            ),
            segment(
                901,
                Some(10),
                Some(true),
                vec![],
                delta_logs(&["files/delta_log/1/10/901/1"]),
            ),
        ];
        let data = build_binlog_collection_data(owned.iter(), &[]).unwrap();
        assert!(data.l0_deltalogs.is_empty());
        assert_eq!(data.partition_l0_deltalogs.len(), 1);
        assert!(data.has_deletes());
    }
}
