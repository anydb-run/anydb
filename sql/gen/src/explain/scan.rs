//! Storage-agnostic scan pushdown model derived from the pushdown plan.

use anydb_base::KeyBound;
use anydb_plan::opt::{PushdownPlan, ReplicaRead as PlanReplicaRead, ScanPushdown, ScanRuntimeStat};

/// One operator executed in the scan pushdown stage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanOperator {
  /// Operator name such as `TableScan`, `Selection` or `Limit`.
  pub op: String,
  /// Rendered detail pairs.
  pub detail_li: Vec<(String, String)>,
}

impl ScanOperator {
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

/// Key range shipped to storage scan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRangeDetail {
  /// Physical table id.
  pub table_id: i64,
  /// Inclusive lower key, rendered as hex.
  pub start_key: String,
  /// Exclusive upper key, rendered as hex.
  pub end_key: String,
}

/// Scan cache statistics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ScanCache {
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
  /// Read a learner replica.
  Learner,
}

impl ReplicaReadMode {
  /// Wire spelling.
  pub const fn keyword(self) -> &'static str {
    match self {
      Self::Leader => "leader",
      Self::Follower => "follower",
      Self::Mixed => "mixed",
      Self::Learner => "learner",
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

/// Scan detail counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ScanDetail {
  /// Block cache hits.
  pub block_cache_hit_cnt: u64,
  /// MVCC versions processed.
  pub processed_version_cnt: u64,
  /// MVCC delete versions skipped.
  pub processed_delete_version_cnt: u64,
  /// Bytes read from the storage layer.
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

/// Execution statistics for the scan stage.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ExecStat {
  /// Requests issued.
  pub request_cnt: u64,
  /// Total wall time in milliseconds.
  pub total_ms: u64,
  /// Time spent waiting on storage, in milliseconds.
  pub process_ms: u64,
  /// Storage CPU time attributed to this scan, in microseconds.
  pub cpu_us: u64,
}

/// Scan pushdown facts attached to an `EXPLAIN (SCAN)` result.
#[derive(Debug, Clone, Default)]
pub struct ScanExplain {
  /// Operators in execution order.
  pub operator_li: Vec<ScanOperator>,
  /// Clamped key ranges.
  pub range_li: Vec<KeyRangeDetail>,
  /// Regions touched.
  pub region_cnt: u32,
  /// Buckets touched.
  pub bucket_cnt: u32,
  /// Bucket metadata version.
  pub bucket_ver: u64,
  /// Scan cache statistics.
  pub scan_cache: ScanCache,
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
  /// Execution statistics.
  pub exec: ExecStat,
}

impl ScanExplain {
  /// Builds scan explain details from one lossless pushdown descriptor.
  ///
  /// `stat` carries runtime counters reported for an executed scan; `None`
  /// renders the planned operator chain with zeroed runtime fields.
  pub fn from_pushdown(push: &PushdownPlan, stat: Option<&ScanRuntimeStat>) -> Self {
    let mut scan = Self {
      operator_li: operator_li(push),
      range_li: range_detail_li(push),
      ..Self::default()
    };
    scan.replica_read.mode = replica_mode(push.read.replica_read);
    scan.replica_read.busy_threshold_ms = push.read.busy_threshold_ms;
    if let Some(stat) = stat {
      scan.region_cnt = stat.region_cnt;
      scan.bucket_cnt = stat.bucket_cnt;
      scan.bucket_ver = stat.bucket_ver;
      scan.scan_cache = ScanCache {
        hit: stat.cache_hit,
        miss: stat.cache_miss,
        evict: stat.cache_evict,
        read_byte: stat.cache_read_byte,
        write_byte: stat.cache_write_byte,
      };
      scan.replica_read.follower_read = stat.follower_read;
      scan.replica_read.leader_read = stat.leader_read;
      if push.read.rc_check_ts {
        scan.rc_check_ts = stat.rc_check_ts;
      }
      scan.paging = Paging {
        round: stat.paging_round,
        first_batch_row: stat.paging_first_batch_row,
        max_batch_row: stat.paging_max_batch_row,
      };
      scan.scan_detail = ScanDetail {
        block_cache_hit_cnt: stat.block_cache_hit,
        processed_version_cnt: stat.processed_version_cnt,
        processed_delete_version_cnt: stat.processed_delete_version_cnt,
        byte_read: stat.byte_read,
        key_scanned: stat.key_scanned,
      };
      scan.lock_resolver = LockResolver {
        resolve_lock_ms: stat.resolve_lock_ms,
        resolved_lock_cnt: stat.resolved_lock_cnt,
      };
      scan.exec = ExecStat {
        request_cnt: stat.request_cnt,
        total_ms: stat.total_ms,
        process_ms: stat.process_ms,
        cpu_us: stat.cpu_us,
      };
    }
    if scan.paging.first_batch_row == 0 {
      scan.paging.first_batch_row = u64::from(push.paging_size);
      scan.paging.max_batch_row = u64::from(push.paging_size);
    }
    scan
  }

  /// Whether any scan pushdown operator was collected.
  pub fn is_empty(&self) -> bool {
    self.operator_li.is_empty()
  }
}

/// Maps the splitter's replica policy onto the rendered mode.
const fn replica_mode(read: PlanReplicaRead) -> ReplicaReadMode {
  match read {
    PlanReplicaRead::Leader => ReplicaReadMode::Leader,
    PlanReplicaRead::Follower => ReplicaReadMode::Follower,
    PlanReplicaRead::LeaderAndFollower => ReplicaReadMode::Mixed,
    PlanReplicaRead::Learner => ReplicaReadMode::Learner,
  }
}

fn operator_li(push: &PushdownPlan) -> Vec<ScanOperator> {
  let mut out = Vec::with_capacity(push.exec_li.len());
  for exec in &push.exec_li {
    out.push(match exec {
      ScanPushdown::TableScan {
        desc,
        primary_col_id_li,
      } => ScanOperator::new("TableScan")
        .with_detail("desc", desc.to_string())
        .with_detail("handle_col_cnt", primary_col_id_li.len().to_string()),
      ScanPushdown::IndexScan {
        desc,
        index_id,
        primary_col_id_len,
        ..
      } => ScanOperator::new("IndexScan")
        .with_detail("index_id", index_id.get().to_string())
        .with_detail("desc", desc.to_string())
        .with_detail("handle_col_len", primary_col_id_len.to_string()),
      ScanPushdown::IndexLookUp {
        index_id,
        primary_col_id_len,
        ..
      } => ScanOperator::new("IndexLookUp")
        .with_detail("index_id", index_id.get().to_string())
        .with_detail("handle_col_len", primary_col_id_len.to_string()),
      ScanPushdown::Selection { pred_li } => {
        ScanOperator::new("Selection").with_detail("predicates", pred_li.len().to_string())
      }
      ScanPushdown::Projection { expr_li } => {
        ScanOperator::new("Projection").with_detail("expr_cnt", expr_li.len().to_string())
      }
      ScanPushdown::PartialAgg {
        group_by_li,
        agg_li,
        streamed,
      } => ScanOperator::new("PartialAgg")
        .with_detail("group_by_cnt", group_by_li.len().to_string())
        .with_detail("agg_cnt", agg_li.len().to_string())
        .with_detail("streamed", streamed.to_string()),
      ScanPushdown::TopN {
        k,
        order_by_li,
        partition_by_li,
        paging_size,
        vector_metric,
      } => ScanOperator::new("TopN")
        .with_detail("k", k.to_string())
        .with_detail("order_cnt", order_by_li.len().to_string())
        .with_detail("partition_cnt", partition_by_li.len().to_string())
        .with_detail("paging_size", paging_size.to_string())
        .with_detail("vector", vector_metric.is_some().to_string()),
      ScanPushdown::Limit {
        limit,
        partition_by_li,
      } => ScanOperator::new("Limit")
        .with_detail("limit", limit.to_string())
        .with_detail("partition_cnt", partition_by_li.len().to_string()),
    });
  }
  out
}

fn range_detail_li(push: &PushdownPlan) -> Vec<KeyRangeDetail> {
  let table_id = push
    .scan_table_id
    .map_or(0, |table| i64::try_from(table.get()).unwrap_or(i64::MAX));
  push
    .range_li
    .iter()
    .map(|range| KeyRangeDetail {
      table_id,
      start_key: bound_hex(&range.begin),
      end_key: bound_hex(&range.end),
    })
    .collect()
}

fn bound_hex(bound: &KeyBound) -> String {
  match bound.as_key() {
    Some(raw) => hex_text(raw),
    None => String::new(),
  }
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
