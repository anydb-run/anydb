//! TiKV coprocessor DAG model derived from the real pushdown decision.

use anydb_base::{KeyBound, KeyRange, ScopeId, TableId, strinc};
use anydb_plan::{
  PlanRef,
  opt::{PushdownPlan, SplitterCtx, TiKvExec, TiKvPushdownSplitter},
};
use anydb_sql_dialect::{PgDialect, SqlDialect};
use anydb_tuple::{
  INDEX_PREFIX_SEP, RECORD_PREFIX_SEP, TABLE_PREFIX, encode_i64, scope_index_range, scope_range,
};

/// One operator packed into the TiKV coprocessor DAG.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TiKvOperator {
  /// Operator name such as `TableScan`, `Selection` or `Limit`.
  pub op: String,
  /// Rendered detail pairs.
  pub detail_li: Vec<(String, String)>,
}

impl TiKvOperator {
  /// Builds one operator.
  pub fn new(op: impl Into<String>) -> Self {
    Self {
      op: op.into(),
      detail_li: Vec::new(),
    }
  }

  /// Adds one detail pair.
  #[must_use]
  pub fn with_detail(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
    self.detail_li.push((key.into(), value.into()));
    self
  }
}

/// Mode A clamped key range shipped to TiKV.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRangeDetail {
  /// Physical table id.
  pub table_id: i64,
  /// Mode A scope id, or zero for Mode B.
  pub scope_id: u64,
  /// Inclusive lower key, rendered as hex.
  pub start_key: String,
  /// Exclusive upper key, rendered as hex.
  pub end_key: String,
}

/// `CopCache` statistics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CopCache {
  /// Cache hits.
  pub hit: u64,
  /// Cache misses.
  pub miss: u64,
  /// Cache entries evicted.
  pub evict: u64,
  /// Bytes read from the cache.
  pub read_byte: u64,
  /// Bytes written into the cache.
  pub write_byte: u64,
}

/// Replica-read statistics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ReplicaRead {
  /// `leader`, `follower` or `mixed`.
  pub mode: ReplicaReadMode,
  /// Busy-threshold in milliseconds.
  pub busy_threshold_ms: u64,
  /// Reads served by followers.
  pub follower_read: u64,
  /// Reads served locally by the leader.
  pub leader_read: u64,
}

/// Replica-read mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReplicaReadMode {
  /// Read only from the leader.
  #[default]
  Leader,
  /// Read only from followers.
  Follower,
  /// Choose per region.
  Mixed,
}

impl ReplicaReadMode {
  /// Wire spelling.
  pub const fn keyword(self) -> &'static str {
    match self {
      Self::Leader => "leader",
      Self::Follower => "follower",
      Self::Mixed => "mixed",
    }
  }
}

/// Adaptive paging rounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Paging {
  /// Rounds executed.
  pub round: u32,
  /// Rows requested in the first batch.
  pub first_batch_row: u64,
  /// Largest batch size reached.
  pub max_batch_row: u64,
}

/// `ScanDetailV2` counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ScanDetail {
  /// RocksDB block cache hits.
  pub rocksdb_block_cache_hit_count: u64,
  /// MVCC versions processed.
  pub processed_version_cnt: u64,
  /// MVCC delete versions skipped.
  pub processed_delete_version_cnt: u64,
  /// Bytes read from the SST layer.
  pub byte_read: u64,
  /// Keys scanned.
  pub key_scanned: u64,
}

/// Lock resolver timing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct LockResolver {
  /// Time spent resolving locks, in milliseconds.
  pub resolve_lock_ms: u64,
  /// Locks resolved.
  pub resolved_lock_cnt: u64,
}

/// `ExecDetailsV2` RPC statistics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RpcStat {
  /// RPCs issued.
  pub request_cnt: u64,
  /// Total RPC wall time in milliseconds.
  pub total_ms: u64,
  /// Time spent waiting on storage, in milliseconds.
  pub process_ms: u64,
}

/// TiKV coprocessor facts attached to an `EXPLAIN (TIKV)` result.
#[derive(Debug, Clone, Default)]
pub struct TiKvDag {
  /// Operators in execution order.
  pub operator_li: Vec<TiKvOperator>,
  /// Clamped key ranges.
  pub range_li: Vec<KeyRangeDetail>,
  /// Regions touched.
  pub region_cnt: u32,
  /// Buckets touched.
  pub bucket_cnt: u32,
  /// Bucket metadata version.
  pub bucket_ver: u64,
  /// Coprocessor cache statistics.
  pub cop_cache: CopCache,
  /// Replica-read policy and counters.
  pub replica_read: ReplicaRead,
  /// Resolved timestamp used by `RcCheckTs`.
  pub rc_check_ts: u64,
  /// Adaptive paging rounds.
  pub paging: Paging,
  /// Scan detail counters.
  pub scan_detail: ScanDetail,
  /// Lock resolver timing.
  pub lock_resolver: LockResolver,
  /// RPC statistics.
  pub rpc: RpcStat,
}

impl TiKvDag {
  /// Derives the operator chain and key ranges from the PostgreSQL splitter.
  pub fn from_plan(plan: &PlanRef) -> Self {
    Self::from_plan_for::<PgDialect>(plan)
  }

  /// Derives the operator chain using dialect `D`'s pushdown policy.
  pub fn from_plan_for<D: SqlDialect>(plan: &PlanRef) -> Self {
    let root = match plan.node(plan.root) {
      Some(anydb_plan::PlanNode::Explain(node)) => node.input,
      _ => plan.root,
    };
    let mut dag = Self::default();
    let Ok(push) = TiKvPushdownSplitter::<D>::new(*plan, SplitterCtx::default()).split(root) else {
      return dag;
    };
    dag.operator_li = operator_li(&push);
    dag.range_li = scan_range_li(plan);
    dag
  }

  /// Whether any coprocessor operator was collected.
  pub fn is_empty(&self) -> bool {
    self.operator_li.is_empty()
  }
}

fn operator_li(push: &PushdownPlan) -> Vec<TiKvOperator> {
  let mut out = Vec::with_capacity(push.exec_li.len());
  for exec in &push.exec_li {
    out.push(match exec {
      TiKvExec::TableScan { desc, scope_id, .. } => TiKvOperator::new("TableScan")
        .with_detail("desc", desc.to_string())
        .with_detail("scope_id", scope_id.map_or(0, ScopeId::get).to_string()),
      TiKvExec::IndexScan {
        desc,
        index_id,
        scope_id,
        ..
      } => TiKvOperator::new("IndexScan")
        .with_detail("index_id", index_id.get().to_string())
        .with_detail("desc", desc.to_string())
        .with_detail("scope_id", scope_id.map_or(0, ScopeId::get).to_string()),
      TiKvExec::Selection { pred_li } => {
        TiKvOperator::new("Selection").with_detail("pred_count", pred_li.len().to_string())
      }
      TiKvExec::Projection { item_cnt } => {
        TiKvOperator::new("Projection").with_detail("item_count", item_cnt.to_string())
      }
      TiKvExec::PartialAgg { kind } => {
        TiKvOperator::new("PartialAgg").with_detail("kind", format!("{kind:?}"))
      }
      TiKvExec::TopN {
        k,
        partition_by,
        vector_metric,
        ..
      } => TiKvOperator::new("TopN")
        .with_detail("k", k.to_string())
        .with_detail("partition_count", partition_by.len().to_string())
        .with_detail("vector", vector_metric.is_some().to_string()),
      TiKvExec::Limit { limit } => {
        TiKvOperator::new("Limit").with_detail("limit", limit.to_string())
      }
    });
  }
  out
}

fn scan_range_li(plan: &PlanRef) -> Vec<KeyRangeDetail> {
  let mut out = Vec::new();
  for node in plan.node_li {
    match node {
      anydb_plan::PlanNode::Scan(scan) => {
        out.push(range_detail(
          scan.table_id,
          scan.scope_id,
          table_range(scan.table_id, scan.scope_id),
        ));
      }
      anydb_plan::PlanNode::IndexScan(scan) => {
        out.push(range_detail(
          scan.table_id,
          scan.scope_id,
          index_range(scan.table_id, scan.index_id.get(), scan.scope_id),
        ));
      }
      _ => {}
    }
  }
  out
}

fn range_detail(table_id: TableId, scope_id: Option<ScopeId>, range: KeyRange) -> KeyRangeDetail {
  KeyRangeDetail {
    table_id: i64::try_from(table_id.get()).unwrap_or(i64::MAX),
    scope_id: scope_id.map_or(0, ScopeId::get),
    start_key: bound_hex(&range.begin),
    end_key: bound_hex(&range.end),
  }
}

fn bound_hex(bound: &KeyBound) -> String {
  match bound.as_key() {
    Some(raw) => hex_text(raw),
    None => String::new(),
  }
}

/// Row range of one table: a Mode A scope or the whole record prefix.
fn table_range(table_id: TableId, scope_id: Option<ScopeId>) -> KeyRange {
  let table = i64::try_from(table_id.get()).unwrap_or(i64::MAX);
  match scope_id {
    Some(scope) => scope_range(table, scope.get()),
    None => table_prefix_range(table, RECORD_PREFIX_SEP),
  }
}

/// Key range of one index: a Mode A scope or the whole index prefix.
fn index_range(table_id: TableId, index_id: u64, scope_id: Option<ScopeId>) -> KeyRange {
  let table = i64::try_from(table_id.get()).unwrap_or(i64::MAX);
  let index = i64::try_from(index_id).unwrap_or(i64::MAX);
  match scope_id {
    Some(scope) => scope_index_range(table, index, scope.get()),
    None => {
      let mut prefix = prefix_bytes(table, INDEX_PREFIX_SEP);
      prefix.extend_from_slice(&encode_i64(index));
      prefix_range(prefix)
    }
  }
}

fn table_prefix_range(table: i64, sep: [u8; 2]) -> KeyRange {
  prefix_range(prefix_bytes(table, sep))
}

fn prefix_bytes(table: i64, sep: [u8; 2]) -> Vec<u8> {
  let mut out = Vec::with_capacity(1 + 8 + 2);
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&encode_i64(table));
  out.extend_from_slice(&sep);
  out
}

fn prefix_range(prefix: Vec<u8>) -> KeyRange {
  let end = strinc(&prefix).map_or(KeyBound::Unbounded, KeyBound::Excluded);
  KeyRange::with_bound(KeyBound::Included(prefix), end)
}

/// Hex rendering through a lookup table instead of per-byte formatting.
fn hex_text(raw: &[u8]) -> String {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  let mut out = String::with_capacity(raw.len().saturating_mul(2));
  for byte in raw {
    out.push(char::from(HEX[usize::from(byte >> 4)]));
    out.push(char::from(HEX[usize::from(byte & 0x0F)]));
  }
  out
}
