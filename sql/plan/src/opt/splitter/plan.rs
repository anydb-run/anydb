//! Splitter data model: TiKV operators, local operators and analysis results.

use anydb_base::{ColId, IndexId, KeyRange, OwnedDatum, ScopeId, SqlType, TableId, TierPolicy};
use anydb_catalog::IndexMeta;
use anydb_expr::{ColumnHint, ExprId, FuncId};
use anydb_sql_dialect::SessionMode;
use xor_filter::FastLocalBloom;

use crate::{
  ir::{AggFunc, PlanId, ScanRoute, SortKey},
  opt::read::{ReadStrategy, ReplicaRead, StaleRead},
};

/// One operator executed inside the TiKV coprocessor.
#[derive(Debug, Clone, PartialEq)]
pub enum TiKvExec {
  /// `TableScan` over the primary key.
  TableScan {
    /// Reverse scan.
    desc: bool,
    /// Handle columns; the virtual scope column is first in Mode A.
    primary_col_id_li: Vec<ColId>,
    /// Mode A scope.
    scope_id: Option<ScopeId>,
  },
  /// `IndexScan` over a secondary index.
  IndexScan {
    /// Reverse scan.
    desc: bool,
    /// Chosen index.
    index_id: IndexId,
    /// Number of handle columns after scope registration.
    primary_col_id_len: u32,
    /// Handle columns aligned with `primary_col_id_len`.
    primary_col_id_li: Vec<ColId>,
    /// Mode A scope.
    scope_id: Option<ScopeId>,
  },
  /// `IndexLookUp` combining an index scan with a table lookup.
  IndexLookUp {
    /// Chosen index.
    index_id: IndexId,
    /// Number of handle columns after scope registration.
    primary_col_id_len: u32,
    /// Handle columns aligned with `primary_col_id_len`.
    primary_col_id_li: Vec<ColId>,
    /// Mode A scope.
    scope_id: Option<ScopeId>,
  },
  /// `Selection` with conjunctive predicates.
  Selection {
    /// Pushed predicates.
    pred_li: Vec<ExprId>,
  },
  /// `Projection`.
  Projection {
    /// Projected expressions.
    expr_li: Vec<ExprId>,
  },
  /// Partial aggregation.
  PartialAgg {
    /// Grouping expressions.
    group_by_li: Vec<ExprId>,
    /// Aggregate references into [`PlanRef::agg_ref_li`].
    agg_li: Vec<u32>,
    /// Whether TiKV streams partial states instead of materializing the hash table.
    streamed: bool,
  },
  /// `TopN` or partition-pruning `TopN`.
  TopN {
    /// Row count per partition or global.
    k: u64,
    /// Order keys, including direction and null placement.
    order_by_li: Vec<SortKey>,
    /// Partition expressions; empty for a global top-N.
    partition_by_li: Vec<u32>,
    /// Paging size; zero disables paging.
    paging_size: u32,
    /// Vector distance metric, when this is a vector top-N.
    vector_metric: Option<FuncId>,
  },
  /// `Limit`.
  Limit {
    /// Row count.
    limit: u64,
    /// Partition expressions; empty for a global limit.
    partition_by_li: Vec<u32>,
  },
}

/// Partial aggregate family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartialAggKind {
  /// `avg`, partial output `(count, sum)`.
  Avg,
  /// `var_pop`, partial output `(count, sum, variance)`.
  ///
  /// The splitter keeps `var_pop` local until the wire carries this state, so
  /// no plan produces this kind yet.
  VarPop,
  /// `var_samp`, partial output `(count, sum, variance)`.
  ///
  /// The splitter keeps `var_samp` local until the wire carries this state, so
  /// no plan produces this kind yet.
  VarSamp,
  /// Any other pushable aggregate.
  Plain(AggFunc),
  /// Several distinct plain aggregate families merged by one local pass.
  PlainList,
}

impl PartialAggKind {
  /// Partial output column order.
  pub const fn output_order(self) -> &'static [PartialColumn] {
    match self {
      Self::Avg => &[PartialColumn::Count, PartialColumn::Sum],
      Self::VarPop | Self::VarSamp => &[
        PartialColumn::Count,
        PartialColumn::Sum,
        PartialColumn::Variance,
      ],
      Self::Plain(_) | Self::PlainList => &[PartialColumn::Sum],
    }
  }
}

/// One column of a partial aggregate result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartialColumn {
  /// `u64` row count.
  Count,
  /// Running sum.
  Sum,
  /// Running variance.
  Variance,
}

/// One operator kept on the coordinator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LocalExec {
  /// Local key-value scan because the index cannot be pushed.
  KvScan,
  /// Predicates TiKV cannot evaluate exactly.
  LocalFilter {
    /// Retained predicates.
    pred_li: Vec<ExprId>,
  },
  /// Final aggregation over partial results.
  FinalAgg,
  /// Stage-two window aggregation.
  WindowAgg,
  /// Stage-two partition top-N.
  PartitionTopN,
  /// Local sort.
  Sort,
  /// Local join; never pushed.
  Join,
  /// Exchange between fragments.
  Exchange,
  /// Duplicate removal.
  Distinct,
  /// Local offset application.
  Limit,
}

/// Origin of a runtime filter hint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeFilterKind {
  /// Static `IN (...)` list.
  StaticIn,
  /// Hash-join build keys.
  HashJoinBuild,
}

/// A runtime Bloom filter hint handed to the storage layer.
#[derive(Debug, Clone)]
pub struct RuntimeFilterHint {
  /// Hint origin.
  pub kind: RuntimeFilterKind,
  /// Canonical key type.
  pub sql_type: SqlType,
  /// Whether the SQL predicate admits `NULL`.
  pub has_null: bool,
  /// Whether collation is binary and therefore hashable.
  pub collation_is_binary: bool,
  /// Estimated build-side cardinality.
  pub build_row_cnt: u64,
  /// Built filter; `None` for a metadata-only hash-join hint.
  pub filter: Option<FastLocalBloom>,
}

impl RuntimeFilterHint {
  /// Whether the hint may cross into TiKV.
  pub fn is_enabled(&self) -> bool {
    !self.has_null && self.collation_is_binary && self.filter.is_some()
  }
}

/// One analyzed query pipeline.
#[derive(Debug, Clone)]
pub struct PushdownPlan {
  /// Operators executed by TiKV.
  pub exec_li: Vec<TiKvExec>,
  /// Operators kept locally.
  pub local_li: Vec<LocalExec>,
  /// TiKV read strategy.
  pub read: ReadStrategy,
  /// Pruned key ranges.
  pub range_li: Vec<KeyRange>,
  /// Paging size selected for the DAG.
  pub paging_size: u32,
  /// Mode A scope.
  pub scope_id: Option<ScopeId>,
  /// Whether a join prevented pushdown.
  pub has_join: bool,
  /// Runtime filter hint derived from large static `IN` lists.
  pub runtime_filter: Option<RuntimeFilterHint>,
  /// Identity output offsets forwarded to `DagRequest.output_offset_li`.
  pub output_offset_li: Vec<u32>,
  /// Output column types used to build the response `FieldType` list.
  pub out_field_li: Vec<SqlType>,
  /// Handle columns forwarded as `IndexScan.primary_column_ids`.
  pub primary_col_id_li: Vec<ColId>,
  /// Coprocessor request type: DAG or `REQ_TYPE_ANALYZE`.
  pub req_type: i64,
  /// Storage source the scan reads.
  pub scan_route: ScanRoute,
  /// Plan node id of the pushed scan, or `None` for a scan-free pipeline.
  pub scan_plan_id: Option<PlanId>,
  /// Logical table id of the pushed scan, or `None` for a scan-free pipeline.
  pub scan_table_id: Option<TableId>,
}

/// One scan leaf of a join, split independently from its siblings.
///
/// A join keeps its `Join` operator local, but each input subtree may still
/// choose its own index, key range and partitioned-table scope. Keeping one
/// pipeline per leaf lets the executor fetch every side as its own DAG instead
/// of forcing one scan shape onto the whole join.
#[derive(Debug, Clone)]
pub struct LeafPushdown {
  /// Plan node id of the leaf's chosen scan, if any.
  pub scan_plan_id: Option<PlanId>,
  /// Logical table read by this leaf.
  pub table_id: Option<TableId>,
  /// Pipeline rooted at the leaf.
  pub plan: PushdownPlan,
}

impl PushdownPlan {
  /// Whether any operator reaches TiKV.
  pub fn has_tikv(&self) -> bool {
    !self.exec_li.is_empty()
  }

  /// Whether a TiKV operator kind is present.
  pub fn has_exec(&self, pred: impl Fn(&TiKvExec) -> bool) -> bool {
    self.exec_li.iter().any(pred)
  }

  /// Whether a local operator kind is present.
  pub fn has_local(&self, pred: impl Fn(&LocalExec) -> bool) -> bool {
    self.local_li.iter().any(pred)
  }
}

/// Context the splitter needs from the optimizer.
#[derive(Debug, Clone)]
pub struct SplitterCtx {
  /// Requested paging size; zero disables paging.
  pub paging_size: u32,
  /// Enable the coprocessor cache.
  pub cop_cache: bool,
  /// Whether an HNSW index was chosen.
  pub hnsw_index: bool,
  /// Catalog metadata of the chosen index.
  pub index_meta: Option<IndexMeta>,
  /// Column hints for pushdown classification.
  pub col_hint_li: Vec<ColumnHint>,
  /// Replica routing hint.
  pub replica_read: ReplicaRead,
  /// Stale-read hint.
  pub stale_read: StaleRead,
  /// Whether text collation is binary and safe for canonical hashing.
  pub collation_is_binary: bool,
  /// Follower-read hedge threshold forwarded to every region request.
  pub busy_threshold_ms: u64,
  /// Whether `READ COMMITTED` may use `RcCheckTs` skip-wait reads.
  pub rc_check_ts: bool,
  /// Placement of the scanned table when the plan node carries none.
  pub tier_policy: TierPolicy,
  /// Session expression mode consulted before coprocessor pushdown.
  pub sql_mode: SessionMode,
  /// Runtime values of statement parameters, indexed by parameter slot.
  pub param_value_li: Vec<OwnedDatum>,
  /// Whether the base table scan's projected columns and missing defaults fit
  /// the real TiKV Row v2 and datum wire contract.
  pub table_scan_pushdown_ok: bool,
  /// Estimated scan row cardinality used to weigh static `IN` range pruning
  /// against a runtime Bloom filter hint.
  pub est_row_cnt: Option<u64>,
}

impl Default for SplitterCtx {
  fn default() -> Self {
    Self {
      paging_size: 0,
      cop_cache: false,
      hnsw_index: false,
      index_meta: None,
      col_hint_li: Vec::new(),
      replica_read: ReplicaRead::Leader,
      stale_read: StaleRead::None,
      collation_is_binary: true,
      busy_threshold_ms: 0,
      rc_check_ts: false,
      tier_policy: TierPolicy::HOT_ONLY,
      sql_mode: SessionMode::default(),
      param_value_li: Vec::new(),
      table_scan_pushdown_ok: true,
      est_row_cnt: None,
    }
  }
}

/// One partition top-N extracted from a window.
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionTopN {
  /// Partition expressions.
  pub partition_by: Vec<u32>,
  /// Order keys.
  pub order_li: Vec<SortKey>,
  /// Rows kept per partition.
  pub k: u64,
}

/// One vector top-N extracted from `ORDER BY distance LIMIT k`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VectorTopN {
  /// Distance metric.
  pub metric: FuncId,
  /// Rows kept.
  pub k: u64,
}

/// Result of aggregating one logical `Aggregate` node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AggAnalysis {
  /// Whether the aggregate may run in TiKV at all.
  pub pushable: bool,
  /// Partial family when pushable.
  pub partial: Option<PartialAggKind>,
  /// Whether the local coordinator must still merge partial results.
  pub two_stage: bool,
  /// Reason a blacklisted aggregate stays local.
  pub reason: Option<&'static str>,
}

/// Runtime counters collected from one TiKV coprocessor execution.
///
/// The executor fills this from `ExecDetailsV2`, paging rounds and lock
/// resolution so `EXPLAIN (ANALYZE, TIKV)` renders measured facts instead of
/// estimates.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DagRuntimeStat {
  /// Regions touched.
  pub region_cnt: u32,
  /// Buckets touched.
  pub bucket_cnt: u32,
  /// Bucket metadata version.
  pub bucket_ver: u64,
  /// MVCC versions processed.
  pub processed_version_cnt: u64,
  /// MVCC delete versions skipped.
  pub processed_delete_version_cnt: u64,
  /// Keys scanned.
  pub key_scanned: u64,
  /// RocksDB block cache hits.
  pub block_cache_hit: u64,
  /// Bytes read from SST.
  pub byte_read: u64,
  /// Coprocessor cache hits.
  pub cache_hit: u64,
  /// Coprocessor cache misses.
  pub cache_miss: u64,
  /// Coprocessor cache entries evicted.
  pub cache_evict: u64,
  /// Bytes read through the cache.
  pub cache_read_byte: u64,
  /// Bytes written through the cache.
  pub cache_write_byte: u64,
  /// Adaptive paging rounds.
  pub paging_round: u32,
  /// Rows requested in the first paging batch.
  pub paging_first_batch_row: u64,
  /// Largest paging batch size reached.
  pub paging_max_batch_row: u64,
  /// RPCs issued.
  pub request_cnt: u64,
  /// Total RPC wall time in milliseconds.
  pub total_ms: u64,
  /// Time spent waiting on storage, in milliseconds.
  pub process_ms: u64,
  /// Time spent resolving locks, in milliseconds.
  pub resolve_lock_ms: u64,
  /// Locks resolved.
  pub resolved_lock_cnt: u64,
  /// Reads served by followers.
  pub follower_read: u64,
  /// Reads served locally by the leader.
  pub leader_read: u64,
  /// Resolved timestamp used by `RcCheckTs`.
  pub rc_check_ts: u64,
  /// TiKV CPU time attributed to this DAG, in microseconds.
  pub tikv_cpu_us: u64,
}

/// Estimated cost of one physical plan node.
///
/// `self_cost` excludes children; `total_cost` includes them. The optimizer
/// fills the fields from table statistics and the splitter forwards them to the
/// `EXPLAIN` renderer.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct PlanCost {
  /// Estimated output rows.
  pub row_cnt: f64,
  /// Cost of this node alone.
  pub self_cost: f64,
  /// Cost of this node and every descendant.
  pub total_cost: f64,
  /// CPU component.
  pub cpu_cost: f64,
  /// I/O component.
  pub io_cost: f64,
  /// Network component.
  pub net_cost: f64,
  /// Average output row width in bytes.
  pub width: f64,
}
