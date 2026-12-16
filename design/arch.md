# Architecture & Evolution Design / 架构设计与演进蓝图

<p align="center">
  <a href="#english"><b>English</b></a> &nbsp;·&nbsp; <a href="#中文"><b>中文</b></a>
</p>

---

<a id="english"></a>

## English

### 1. Positioning: What Kind of DuckDB Read Node Is This?

In DuckDB, external data extensions (`mysql`, `postgres`, `sqlite`, `parquet`, `iceberg`) all execute through the same pull-based **`TableFunction` 4-phase state machine** (`bind` → `init_global_state` → `init_local_state` / `claim_batch` → `exec`). Even extensions that support `ATTACH ... (TYPE ...)` via `StorageExtension` only add catalog syntactic sugar on top of a `TableFunction` scanner.

However, DuckDB scanners fall into two distinct architectural archetypes:

| Dimension | Remote Compute Scanner (`mysql_scan`) | Lakehouse File Scanner (`iceberg_scan` / `parquet_scan`) | `milvus_backup_scan` (This Repository) |
| --- | --- | --- | --- |
| **Server-side compute** | Remote DB handles file layout, MVCC, filtering, and projection | None — reader resolves manifests, files, and deletes itself | None — reader resolves backup metadata, binlogs/bundles, and tombstones itself |
| **Wire / on-disk orientation** | Row-oriented network protocol (must transpose rows → columns) | Columnar Parquet pages | Columnar Parquet pages (bare or embedded inside `0xfffabc` v1 envelopes) |
| **File-to-table layout** | Single query result stream | **Horizontal splits**: each Parquet file holds full rows (`UNION ALL`) | **Vertical + Horizontal splits**: v1 stores 1 column per file, requiring **lockstep horizontal zipping** across files per segment |
| **Engine integration** | Thin SQL generator + socket row copier | C++ extensions can reuse DuckDB's internal `MultiFileReader` / `ParquetReader` | Pure Rust on **DuckDB C API v2** (`C_STRUCT_UNSTABLE`): no access to internal C++ readers; uses DuckDB `FileSystem` (`httpfs`) + in-house pure-Rust decoders |

**Key takeaway:** `milvus-backup-duckdb-reader` is **not** a thin `mysql_scan` wrapper — it is a **self-contained micro-`iceberg_scan`** built on DuckDB's C Extension API v2, with an embedded columnar zipper to reconstruct vertically partitioned Milvus segments. Query planning (projection pushdown, thread count, `LIMIT` early termination, filter execution) belongs strictly to **DuckDB**; our extension is purely a **Read source operator**.

---

### 2. DuckDB Read Lifecycle Mapping

Every table function in this extension maps onto DuckDB's four execution callbacks. Keeping strict discipline across these four phases prevents both S3 latency spikes and memory bloat:

| DuckDB Phase | Execution Frequency | Standard Responsibility | Target Behavior in `milvus_backup_scan` |
| --- | --- | --- | --- |
| **1. `bind` → `BindData`** | Once at compile/plan time (also runs on `EXPLAIN` / `DESCRIBE`) | Read top-level schema metadata only; declare output columns and cardinality estimate; avoid heavy data/manifest I/O | Read `backup_meta.json` + `collection_meta.json`, resolve collection schema (`TargetKind`), record lightweight backup/collection handles |
| **2. `init_global_state` → `GlobalState`** | Once when execution actually starts (`InitColumnData` projection is now known) | Expand manifest/split queue (`AtomicUsize`), initialize shared cross-split state, configure `max_threads` | Enumerate `DataSegment` queue (reading Snapshot Avro manifests here rather than in `bind`) and load **collection-wide L0 tombstones** |
| **3. `init_local_state` + `claim_batch` → `LocalState`** | Per worker thread, lock-free | Claim one split from `GlobalState`; hold thread-private file handles, page decoders, and scratch buffers | Claim one `DataSegment`, load **segment-local deltalogs**, and open projected column cursors (`SegmentCursor`) |
| **4. `exec` → `&mut DataChunk`** | Repeatedly pulled per worker (up to 2,048 rows per call; `0` signals split EOF) | Decode columnar pages, apply delete mask, copy slices directly into DuckDB `Vector`s | Advance `SegmentCursor` in lockstep, filter via L0 + segment tombstones, write surviving values into columnar `DataChunk` vectors |

---

### 3. Five Core Abstractions

The entire codebase rests on five domain abstractions:

1. **`FileView` — Nestable Zero-Copy Byte Window `(BlockSource, base, len)`**
   - Abstracts *where* bytes live (local disk, `s3://` range requests via `httpfs`, or in-memory test buffers) and *how* Parquet payloads are framed (whole `.parquet` files in storage v2/v3 vs `[offset, offset + len)` slices inside storage-v1 `0xfffabc` event envelopes).
   - Parquet and Avro decoders operate exclusively on `FileView` and never know whether they are reading an S3 object or an embedded v1 event.

2. **`DataSegment` & `Tombstones` — Format-Agnostic Scan Inputs**
   - Normalizes Milvus 2.x binlog metadata (`meta/*.json` + candidate path reconstruction) and Milvus 3.0 snapshot bundles (`SnapshotMetadata` JSON → per-segment Avro manifests → `milvus-storage` manifests) into two uniform structures:
     - `DataSegment`: one segment's candidate insert files (`SegmentFile { candidates, declared }`) and segment-local delta files — the unit of parallel work claimed by DuckDB threads.
     - `Tombstones`: `HashMap<Pk, u64>` storing the maximum delete TSO per primary key. Because Milvus TSOs are monotonic per key, all three physical deltalog formats collapse into one predicate: a row `(pk, insert_ts)` is suppressed iff `delete_ts > insert_ts`.

3. **`ChunkReader` → `Page` / `ColumnData` — Minimal Dremel Columnar Decoder**
   - Pure-Rust Thrift compact footer parser, RLE/bit-packing hybrid decoder, and DataPage v1/v2 + dictionary reader (`ZSTD`, `SNAPPY`, `UNCOMPRESSED`).
   - Exposes physical Parquet values + `(def_levels, rep_levels)` without pulling in `arrow-rs` / `parquet` crate weight or C++ dependencies, keeping native and `wasm32` builds small and fast.

4. **`SegmentCursor` / `ColumnCursor` — Cross-File Lockstep Zipper**
   - Within a single Milvus segment, field A may span two v1 envelope files, fields B and C may share one v2/v3 column-group Parquet file, field D may be absent due to schema evolution (`AllNull`), field E may be pruned by projection pushdown (`AllNull`), and hidden `(pk, __timestamp)` cursors may run alongside user columns for delete filtering.
   - `SegmentCursor` drives all active `ColumnCursor`s in strict row-number lockstep and raises an error immediately if any field log ends prematurely.

5. **`TargetKind` — Schema-Authoritative Type Bridge**
   - Parquet physical types alone cannot distinguish Milvus semantics (`FloatVector`, `SparseFloatVector`, `VarChar`, `JSON`, `Text`, and `Geometry` are all stored as Parquet `BYTE_ARRAY`; `Int8`/`Int16` are stored as `INT32`).
   - `TargetKind` uses `collection_meta.json` as the single source of truth to map decoded bytes onto DuckDB `LogicalType`s and `Vector` writers (`FLOAT[dim]`, `STRUCT(indices UINTEGER[], values FLOAT[])`, `LIST`, `VARCHAR`, `BLOB`).

---

### 4. Target Module Architecture & Dependency DAG

Notice there is **no `plan.rs`**: DuckDB owns query planning, while L2 (`meta` + `snapshot`) owns **backup metadata & segment discovery**. Every dependency edge points strictly downward (DAG):

```mermaid
flowchart TD
    subgraph L3["L3: functions/ — DuckDB Read Operators (Table / Scalar Functions)"]
        Ver["functions/version.rs"]
        Bkp["functions/backups.rs"]
        Col["functions/collections.rs"]
        ScanMod["functions/scan/mod.rs (bind + callbacks)"]
        ScanCur["functions/scan/cursor.rs (SegmentCursor + lockstep)"]
        ScanDec["functions/scan/decode.rs (Dremel LIST + LOB + Sparse)"]
        ScanSink["functions/scan/sink.rs (DataChunk vector writers)"]
        Out["functions/output.rs (shared bind & vector helpers)"]
        ScanMod --> ScanCur
        ScanCur --> ScanDec
        ScanMod --> ScanSink
        Bkp --> Out
        Col --> Out
        ScanSink --> Out
    end

    subgraph L2["L2: backup/ — Backup Metadata, Segments & Field Attribution"]
        Meta["backup/meta.rs (JSON models + unified stats & segments)"]
        Seg["backup/segment.rs (ResolvedSegment & 4-tier field_id)"]
        Snap["backup/snapshot.rs (3.0 bundle & manifest walker)"]
        Paths["backup/paths.rs (source key -> backup path candidates)"]
        Schema["backup/schema.rs (Milvus schema & TargetKind)"]
        Meta --> Snap
        Meta --> Paths
        Seg --> Meta
    end

    subgraph L1["L1: format/ — Single-File Physical Decoders"]
        Parquet["format/parquet/ (footer, thrift, rle, decode, codec)"]
        Avro["format/avro.rs (OCF + raw binary reader)"]
        Binlog["format/binlog.rs (v1 0xfffabc envelope & sniffer)"]
        Tomb["format/tombstone.rs (3 deltalog shapes -> Pk/ts)"]
        Tomb --> Binlog
        Tomb --> Parquet
    end

    subgraph L0["L0: Base I/O & Error Primitives"]
        IO["io.rs (BlockSource, FileView, FS read/JSON helpers)"]
    end

    Bkp --> Meta
    Col --> Meta
    Col --> Schema
    ScanMod --> Meta
    ScanMod --> Schema
    ScanCur --> Tomb
    ScanCur --> Binlog
    ScanCur --> Parquet
    Snap --> Avro
    Snap --> IO
    Meta --> IO
    Parquet --> IO
    Binlog --> IO
    Avro --> IO
```

#### Why This Layering Eliminates Current Structural Smells
- **Breaks `binlog → parquet` inversion**: Moving `BlockSource` and `FileView` from `parquet/mod.rs` into `io.rs` puts container framing (`binlog.rs`) and columnar decoding (`parquet/`) on equal footing above `io.rs`.
- **Breaks `snapshot ↔ meta` and `snapshot → scan` cycles**: Moving generic `read_required` / `parse_json` helpers into `io.rs` and defining `DataSegment` / `SegmentFile` in L2 allows `snapshot.rs` to depend *only* on `io` + `avro`, with `meta.rs` calling `snapshot.rs` one-way.
- **Splits the 1,873-line `scan.rs` monolith**: `functions/scan/` becomes a directory matching the Read operator's internal pipeline (`mod.rs` lifecycle & registration, `cursor.rs` segment alignment, `decode.rs` logical decoding, `sink.rs` DuckDB vector writing), while keeping the one-function-per-entry convention under `crates/core/src/functions/`.

---

### 5. Compatibility & Writer-Quirk Reference Matrix

The hardest maintenance burden in this repository is preserving compatibility across four generations of Milvus (`2.2` → `3.0`) and `milvus-backup` writers. All historical quirks must stay isolated inside entrance adapters (`paths.rs`, `snapshot.rs`, `tombstone.rs`, and file-attribution resolution) rather than leaking into core decoders:

| Quirk Area | Writer Generation / Condition | On-Disk Reality | Reader Resolution Rule |
| --- | --- | --- | --- |
| **Backup format tag** | Older `milvus-backup` | `backup_meta.json` omits `format` or writes `""` | Empty/missing `format` defaults to `"binlog"`; `"snapshot"` selects bundle mode |
| **Binlog path layout** | Pre-`group_id` vs modern `milvus-backup` | `log_path` in `segment_meta.json` is the *source* bucket key; modern backups insert a `{group_id}` directory (often equal to `{segment_id}`, yielding `.../47/47/...`), older backups omit it | `paths::backup_log_paths` emits ordered candidates (with group dir first, without group dir second) and probes via `FileSystem` |
| **L0 delta partition path** | Milvus 2.4–2.6 L0 segments | Source key may carry a real partition ID while backup stores L0 delta under partition `-1` without a group level; `l0_segments` may live only in `full_meta.json` | `meta::read_collections` merges missing `l0_segments` from `full_meta.json`; `paths.rs` appends `-1` partition fallback candidates |
| **Insert file `field_id` attribution** | v1 envelope vs v2 column groups vs v3 `milvus-storage` | `segment_meta.json` omits `fieldID` for `RowID` (`0`, proto default) and writes `column_group_id` instead of `field_id` in Milvus 2.6+ | 4-tier precedence: (1) v1 envelope descriptor `field_id` → (2) Parquet Thrift schema `field_id` → (3) footer KV `group_field_id_list` → (4) meta-declared `fieldID` |
| **Deltalog physical shape** | Storage v1 / v1 `MULTI_FIELD` / Storage v2–v3 | 3 shapes: (a) v1 envelope with 1 UTF-8 JSON column (`val`/`delta`/field-id); (b) v1 envelope with `extras.version == "MULTI_FIELD"` 2-col `{pk, ts}` Parquet; (c) bare 2-col `{pk, ts}` Parquet | `tombstone.rs` sniffs magic + descriptor extras; bare `{pk, ts}` locates columns positionally (`0`, `1`) |
| **Snapshot segment manifests** | Snapshot `format_version < 6` vs `>= 6` | `>= 6` writes Avro OCF (`Obj\x01`) with embedded writer schema; `< 6` writes headerless raw Avro binary | `snapshot.rs` sniffs `Obj\x01`; `< 6` falls back to static versioned schemas `V1`–`V5` |
| **`TEXT` LOB encoding** | `milvus-storage` packed Parquet | Values may carry a 1-byte LOB header: `0x00` + inline UTF-8 bytes, or `0x01` + 24-byte external Vortex file reference | Inline `0x00` strips prefix; `0x01` (24B) raises an explicit unsupported Vortex LOB error |

---

### 6. Staged Evolution Roadmap

#### Stage 0: Test Guardrails & Latent Bug Fixes
- Wire `cargo test -p milvus_backup_core` into `Makefile` and CI (`default-members = ["crates/native"]` currently causes bare `cargo test` to skip `core` unit tests).
- Pin floating `@main` references in `.github/workflows/MainDistributionPipeline.yml`.
- Fix latent binary bugs: `avro.rs` fixed-size `AvroSchema::Fixed(usize)` decoding (no length prefix on wire), `parquet/decode.rs` `u32` → `usize` byte offsets for >4 GB column chunks, and `wasm32` checked `u64 → usize` file offsets.

#### Stage 1: Module Boundaries & Acyclic Dependencies (Pure Structural Refactor)
- Extract `io.rs` (`BlockSource`, `FileView`, `FileSystem` read/JSON helpers) and `output.rs` (shared DuckDB list/vector helpers).
- Decouple `snapshot.rs` from `scan.rs` and `meta.rs` so `meta.rs → snapshot.rs` is strictly one-way.
- Split `scan.rs` into `scan/{mod,cursor,decode,sink}.rs` and collapse `ScanFunction` + `ScanAtPathFunction` into `ScanFunction { at_path: bool }`.

#### Stage 2: Columnar Execution & Lifecycle Alignment (Performance)
- **Defer heavy manifest reads**: Move Snapshot Avro manifest enumeration from `bind` to `init_global_state` so `EXPLAIN` / `DESCRIBE` only touch top-level metadata JSON.
- **Scope tombstones by lifetime**: Keep collection-level L0 tombstones in `GlobalState`, but load segment-local deltalogs lazily in `LocalState` per segment (bounding peak memory and accelerating `LIMIT` queries).
- **Eliminate row-wise `Cell` boxing**: Stream Parquet pages directly through `FieldCursor` as columnar batches + validity/selection masks into `scan/sink.rs`, removing per-row `Vec<u8>` allocations and `.cloned()` copies.

#### Stage 3: Quirk Isolation & S3 I/O Pruning
- Encapsulate the 4-tier field attribution and candidate path probing behind explicit adapter APIs, skipping S3 footer reads on unprojected single-field files when metadata attribution is unambiguous.
- Harden Snapshot `V1`–`V5` raw Avro schemas with dedicated unit tests (replacing fragile whitespace-sensitive string `.replace()` chaining) and tighten `TEXT` LOB flag detection using column metadata rather than leading-byte heuristics alone.

---
---

<a id="中文"></a>

## 中文

### 1. 架构定位：这是一个怎样的 DuckDB Read 节点？

在 DuckDB 中，所有外部数据源扩展（`mysql`、`postgres`、`sqlite`、`parquet`、`iceberg`）落到执行层都是同一个拉取式（pull-based）**`TableFunction` 四阶段状态机**（`bind` → `init_global_state` → `init_local_state` / `claim_batch` → `exec`）。像 `mysql` 支持的 `ATTACH ... (TYPE mysql)` 只是外层多包了一层 `StorageExtension` 目录映射语法糖（目前 DuckDB C API v2 尚未向纯 Rust 扩展开放），底层扫描依然走 `TableFunction`。

但外部扫描算子在架构上分属两个截然不同的流派：

| 对比维度 | 远程计算下推型（`mysql_scan`） | 湖仓文件清单型（`iceberg_scan` / `parquet_scan`） | 本仓库（`milvus_backup_scan`） |
| --- | --- | --- | --- |
| **服务端计算能力** | 远端数据库包办存储寻址、MVCC、过滤与列裁剪 | 无服务端——算子自己解析 Manifest、数据文件与 Delete 文件 | 无服务端——算子自己解析备份元数据、Binlog/Snapshot 与 Tombstone |
| **协议 / 物理朝向** | 按行返回的网络流（被迫逐行转列写入 `DataChunk`） | 列式 Parquet Page | 列式 Parquet Page（裸文件，或嵌在 `0xfffabc` v1 信封内） |
| **文件与表的切片关系** | 单条 SQL 结果流 | **水平切分**：每个 Parquet 文件包含完整行，纵向拼接即可 | **垂直 + 水平混合切分**：v1 每个字段独立成文件，同一 Segment 内必须**跨文件按行号横向拉链对齐（Zip）** |
| **引擎集成边界** | 极薄的 SQL 拼接器 + Socket 搬运工 | C++ 内部扩展可直接复用 DuckDB 内置 `MultiFileReader` / `ParquetReader` | 基于 **DuckDB C API v2**（`C_STRUCT_UNSTABLE`）的纯 Rust 实现：无法调用内部 C++ 读取器，基于 DuckDB `FileSystem`（`httpfs`）自研纯 Rust 解码栈 |

**核心结论**：`milvus-backup-duckdb-reader` 在基因上不是 `mysql_scan`，而是**跑在 DuckDB C API v2 上的“微缩版自包含 `iceberg_scan` + 多列横向拉链器”**。查询计划（投影下推、并发度、`LIMIT` 提前终止、过滤算子）100% 由 **DuckDB Planner/Executor** 负责；本扩展纯粹是一个 **Read 源算子节点**。

---

### 2. 对齐 DuckDB Read 算子的四阶段生命周期

把职责严格安放在正确的生命周期钩子中，是避免 S3 请求放大和内存暴涨的关键：

| DuckDB 阶段 | 调用时机与频率 | 标准职责边界 | `milvus_backup_scan` 目标行为 |
| --- | --- | --- | --- |
| **1. `bind` → `BindData`** | SQL 编译/规划期单线程跑一次（`EXPLAIN` / `DESCRIBE` 也会触发） | 只读顶层 Schema 元数据，声明输出列名/类型与行数预估；**严禁重度 I/O** | 仅读取 `backup_meta.json` 与 `collection_meta.json`，解析 `TargetKind` 输出列定义，记录轻量级定位信息 |
| **2. `init_global_state` → `GlobalState`** | 查询真正启动执行时单线程跑一次（此时 `InitColumnData` 投影列已知） | 展开分片文件队列（`AtomicUsize` 抢任务游标）、构建跨分片共享状态、计算 `max_threads` | 展开 `DataSegment` 列表（Snapshot 模式下在此处读取 `.avro` Manifest 而非 `bind` 阶段），加载**跨分片共享的 Collection 级 L0 Tombstones** |
| **3. `init_local_state` + `claim_batch` → `LocalState`** | 每个 Worker 线程独立持有一份，全程无锁 | 从全局队列原子认领一个分片；维护线程私有的文件句柄、解压缓冲与游标 | 认领一个 `DataSegment`，按需加载**该 Segment 私有的局部 deltalog**，打开投影列构建 `SegmentCursor` |
| **4. `exec` → `&mut DataChunk`** | Worker 线程循环被拉取（每次最多填 2,048 行，填 `0` 行代表当前分片读完） | 解码列式 Page，套用删除掩码，批量切片写入 DuckDB `Vector` | 锁步推进 `SegmentCursor`，联合 L0 + Segment 局部 Tombstone 过滤，将存活数据批量写入列式 `DataChunk` |

---

### 3. 五大核心抽象

整个代码库围绕以下 5 个核心抽象运转：

1. **`FileView` —— 可嵌套的零拷贝字节窗口 `(BlockSource, base, len)`**
   - 同时抹平**存储介质差异**（本地文件、`httpfs` 的 S3 Range 请求、单测内存 `Vec<u8>`）与**容器封装差异**（Storage v2/v3 的裸 `.parquet` 文件 vs Storage v1 `0xfffabc` 信封内部某一段 `[offset, offset + len)` 的内嵌 Parquet payload）。
   - 上层 Parquet 与 Avro 解码器只面向 `FileView` 编程，完全感知不到底层是本地磁盘、S3 还是信封切片。

2. **`DataSegment` 与 `Tombstones` —— 抹平两代备份格式的物理扫描输入**
   - 将 Milvus 2.x 的 `meta/*.json`（含源集群路径候选重定位）与 Milvus 3.0 Snapshot 的 `SnapshotMetadata → Avro SegmentManifest → milvus-storage Manifest` 统一收敛为两类执行输入：
     - `DataSegment`：单个 Segment 下的待读插入文件列表（`SegmentFile { candidates, declared }`）及局部删除日志列表——对应 DuckDB 多线程并行的最小认领单元。
     - `Tombstones`：`HashMap<Pk, u64>`，记录每个主键的最大删除 TSO。利用同一主键 TSO 单调递增的性质，把 3 种物理 deltalog 形态压缩为唯一判定式：`delete_ts > insert_ts`。

3. **`ChunkReader` → `Page` / `ColumnData` —— 极简纯 Rust Dremel 列块解码器**
   - 自包含的 Thrift Compact Footer 解析器、RLE/Bit-Packing 混合解码器与 DataPage v1/v2 + Dictionary 读取器（支持 `ZSTD`、`SNAPPY`、`UNCOMPRESSED`）。
   - 只暴露 Parquet 物理类型与 `(def_levels, rep_levels)`，不引入庞大的 `arrow-rs` 或 C++ 依赖，保证原生扩展与 `wasm32` 产物体积精简。

4. **`SegmentCursor` / `ColumnCursor` —— 跨文件多列锁步拉链游标**
   - 同一 Segment 内：字段 A 可能跨 2 个 v1 信封文件，字段 B/C 可能共享同一个 v2/v3 列组 Parquet 文件，字段 D 因动态加列（Schema Evolution）不存在文件（`AllNull`），字段 E 因投影下推被裁剪（`AllNull`），同时尾部还可能挂载隐藏的 `(pk, __timestamp)` 过滤游标。
   - `SegmentCursor` 驱动所有列按行号严格锁步前进（lockstep），一旦任意数据列提前耗尽立即报错拦截损坏分片。

5. **`TargetKind` —— 以 Collection Schema 为权威的类型桥接器**
   - Parquet 物理类型无法区分 Milvus 业务语义（如 `FloatVector`、`SparseFloatVector`、`VarChar`、`JSON`、`Text`、`Geometry` 在 Parquet 底层全是 `BYTE_ARRAY`；`Int8`/`Int16` 全是 `INT32`）。
   - `TargetKind` 以 `collection_meta.json` 的 Schema 为唯一权威，决定如何将底层字节解释并写入 DuckDB 的 `FLOAT[dim]`、`STRUCT(indices, values)`、`LIST`、`VARCHAR` 或 `BLOB` 向量。

---

### 4. 目标模块分层与单向依赖图（无需 `plan.rs`）

这里**不设 `plan.rs`**：查询规划归 DuckDB，L2（`meta` + `snapshot`）的职责是**备份目录解析与 Segment 清单发现（Metadata & Segment Discovery）**。所有模块遵循严格自底向上的有向无环依赖（DAG）：

| 层级 | 模块 | 核心职责与依赖边界 |
| --- | --- | --- |
| **L3：DuckDB Read 算子层（`functions/`）** | `functions/{version,backups,collections,output}.rs`、`functions/scan/{mod,cursor,decode,sink}.rs` | 统一由 `functions/mod.rs` 注册 DuckDB 函数并实现四阶段回调。`scan/` 按生命周期拆为入口注册（`mod`）、锁步游标（`cursor`）、逻辑解码（`decode`）、向量写入（`sink`）；共用 `output.rs` 写入与参数辅助 |
| **L2：备份元数据与 Segment 发现层（`backup/`）** | `backup/{meta,segment,snapshot,paths,schema}.rs` | 解析备份目录、执行单遍 Segment 打开与四级 `field_id` 归属（`segment.rs`），向 L3 提供**统计信息**与 **`DataSegment` 清单**。`snapshot.rs` 仅依赖 `io` + `format/avro`，由 `meta.rs` 单向调用 |
| **L1：单文件物理格式层（`format/`）** | `format/parquet/`、`format/{avro,binlog,tombstone}.rs` | 纯单文件/字节流解码器，不感知备份目录结构或 DuckDB 表函数，仅依赖 L0 |
| **L0：基础 I/O 与错误原语层** | `io.rs` | 提供 `BlockSource`、`FileView` 以及通用 `FileSystem` 字节/JSON 读取辅助，解除 `binlog → parquet` 的倒挂依赖 |

---

### 5. Milvus 历代格式兼容与“怪癖（Quirks）”速查矩阵

本仓库接手门槛最高的部分，在于兼容 Milvus `2.2` → `3.0` 及历代 `milvus-backup` 留下的盘上格式差异。所有历史兼容启发式逻辑必须收敛在入口适配层，不得侵入核心执行引擎：

| 兼容维度 | 触发版本 / Writer 条件 | 盘上真实形态（Quirk） | 读取端收敛规则 |
| --- | --- | --- | --- |
| **备份格式标识** | 早期 `milvus-backup` | `backup_meta.json` 缺失 `format` 字段或为空串 `""` | 缺失或空串一律视为 `"binlog"`；显式 `"snapshot"` 走 Bundle 路径 |
| **Binlog 目录层级** | 引入 `group_id` 前后的 `milvus-backup` | `segment_meta.json` 的 `log_path` 记录的是**源集群**对象键；新版备份路径多一层 `{group_id}`（常等于 `{segment_id}`，形如 `.../47/47/...`），老版无此层 | `paths::backup_log_paths` 生成有序候选列表（带 group 优先，不带次之），打开时逐一探测 |
| **L0 Delta 分区归属** | Milvus 2.4–2.6 L0 段 | 源路径可能是真实 partition ID，备份落盘却在 `-1` 分区且无 group 目录；部分 2.6 备份只在 `full_meta.json` 记录 `l0_segments` | `meta::read_collections` 自动从 `full_meta.json` 补齐缺失 L0；`paths.rs` 追加 `-1` 分区候选路径 |
| **数据文件 `field_id` 归属** | v1 信封 vs v2 列组 vs v3 `milvus-storage` | `RowID`（field `0`）因 proto 默认值省略 `fieldID`；Milvus 2.6+ 列组把 `column_group_id` 写进了 meta 的 `fieldID` 字段 | 四级优先级回退：(1) v1 信封头 `field_id` → (2) Parquet Thrift Schema `field_id` → (3) Footer KV `group_field_id_list` → (4) Meta 声明的 `fieldID` |
| **Deltalog 物理形态** | Storage v1 / v1 `MULTI_FIELD` / Storage v2–v3 | 共 3 种：(a) v1 信封内单列 UTF-8 JSON（列名在 `val`/`delta`/field-id 间漂移）；(b) v1 信封 `extras.version == "MULTI_FIELD"` 双列 `{pk, ts}` Parquet；(c) 裸双列 `{pk, ts}` Parquet | `tombstone.rs` 嗅探魔数与信封头；双列 Parquet 按列位置 `0`/`1` 定向读取 |
| **Snapshot 分片清单** | Snapshot `format_version < 6` vs `>= 6` | `>= 6` 为带内嵌 Schema 的 Avro OCF（`Obj\x01`）；`< 6` 为无头裸 Avro 二进制 | `snapshot.rs` 嗅探 `Obj\x01`；`< 6` 按版本号回退匹配静态 Schema `V1`–`V5` |
| **`TEXT` 列 LOB 前缀** | `milvus-storage` 打包 Parquet | 值首字节带标记：`0x00` + 内联 UTF-8 正文，或 `0x01` + 24 字节外部 Vortex 文件引用 | `0x00` 剥离首字节返回；`0x01`（24B）明确报错提示暂不支持外部 Vortex LOB |

---

### 6. 三阶段重构演进路线

#### 第 0 步：补齐测试护栏与修复潜伏二进制 Bug
- 将 `cargo test -p milvus_backup_core` 接入 `Makefile` 与 CI（解决 `default-members = ["crates/native"]` 导致默认 `cargo test` 漏跑核心单测的问题）。
- 锁定 `.github/workflows/MainDistributionPipeline.yml` 中的 `@main` 浮动分支引用。
- 修复底层潜伏 Bug：`avro.rs` 中 `AvroSchema::Fixed(usize)` 定长无前缀解码、`parquet/decode.rs` 中 `u32` 字节偏移改为 `usize`（防止 >4 GB 列块溢出）、以及 `wasm32` 下 `u64 → usize` 文件偏移安全转换。

#### 阶段 1：模块边界对齐与单向依赖重构（纯结构调整，行为零变更）
- 抽离 `io.rs`（`BlockSource`、`FileView`、基础读取辅助）与 `output.rs`（共享 DuckDB Vector 写入辅助）。
- 解耦 `snapshot.rs` 对 `scan.rs` 和 `meta.rs` 的反向依赖，收敛为 `meta.rs → snapshot.rs` 单向调用。
- 将 1,873 行的 `scan.rs` 拆分为 `scan/{mod,cursor,decode,sink}.rs`，并用 `ScanFunction { at_path: bool }` 合并重复的双重载样板代码。

#### 阶段 2：列式流式执行与生命周期归位（性能优化）
- **`bind` 减负**：将 Snapshot 模式下遍历读取 `.avro` Manifest 的重 I/O 从 `bind` 推迟至 `init_global_state`，保证 `EXPLAIN` / `DESCRIBE` 秒回。
- **Tombstone 作用域分级**：Collection 级 L0 Tombstone 留在 `GlobalState` 共享，Segment 局部的 deltalog 下沉至线程私有的 `LocalState` 按需加载并随 Segment 释放，降低内存峰值与 `LIMIT` 首行延迟。
- **消除逐行 `Cell` 装箱与深拷贝**：废弃 `VecDeque<Cell>` 中间层，让 `FieldCursor` 按 Parquet Page 流式产出列式批次与有效位掩码，在 `scan/sink.rs` 中直接批量写入 DuckDB `Vector`。

#### 阶段 3：历史怪癖隔离加固与 S3 请求裁剪
- 将四级 `field_id` 归属与候选路径探测封装为独立策略接口；在元数据归属明确的单列文件场景下跳过未投影列的 S3 Footer 读取。
- 为 Snapshot `V1`–`V5` 静态 Avro Schema 补齐独立单测并消除对缩进敏感的 `.replace()` 链式字符串替换；结合列级元数据收紧 `TEXT` LOB 首字节判定。
