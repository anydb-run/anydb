//! Splitter data model: TiKV operators, local operators and analysis results.

use anydb_base::{ColId, IndexId, KeyRange, ScopeId, SqlType, TierPolicy};
use anydb_catalog::IndexMeta;
use anydb_expr::{ColumnHint, ExprId, FuncId};
use xor_filter::FastLocalBloom;

use crate::{
  ir::{AggFunc, ScanRoute, SortKey},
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
  /// `Selection` with conjunctive predicates.
  Selection {
    /// Pushed predicates.
    pred_li: Vec<ExprId>,
  },
  /// `Projection`.
  Projection {
    /// Number of projected items.
    item_cnt: u32,
  },
  /// Partial aggregation.
  PartialAgg {
    /// Partial family.
    kind: PartialAggKind,
  },
  /// `TopN` or partition-pruning `TopN`.
  TopN {
    /// Row count per partition or global.
    k: u64,
    /// Partition expressions; empty for a global top-N.
    partition_by: Vec<u32>,
    /// Paging size; zero disables paging.
    paging_size: u32,
    /// Vector distance metric, when this is a vector top-N.
    vector_metric: Option<FuncId>,
  },
  /// `Limit`.
  Limit {
    /// Row count.
    limit: u64,
  },
}

/// Partial aggregate family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartialAggKind {
  /// `avg`, partial output `(count, sum)`.
  Avg,
  /// `var_pop`, partial output `(count, sum, variance)`.
  VarPop,
  /// `var_samp`, partial output `(count, sum, variance)`.
  VarSamp,
  /// Any other pushable aggregate.
  Plain(AggFunc),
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
      Self::Plain(_) => &[PartialColumn::Sum],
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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalExec {
  /// Local key-value scan because the index cannot be pushed.
  KvScan,
  /// Predicates TiKV cannot evaluate exactly.
  LocalFilter {
    /// Number of retained predicates.
    pred_cnt: u32,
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
