//! Physical plan optimization with `(PlanId, PropHash)` memoization.
//!
//! Competes access paths (`TableScan`, `IndexOnly`, `IndexLookUp`, `IndexMerge`)
//! and join algorithms (`HashJoin`, `MergeJoin`, `IndexJoin`, `NestedLoopJoin`)
//! under an explicit CPU, sequential/random I/O, and RPC/network cost model.
//! Memoization keys on `(PlanId, PropHash)` so both time and memory stay
//! bounded by `O(V * |P|)`.

use core::hash::Hash;

use anydb_base::{ColId, IndexId, SqlType, TableId};
use anydb_catalog::TableMeta;
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_sql_ir::JoinKind;
use ihash::{HashMap, HashMapExt, HashSet};

use super::{
  cost::{ColSource, col_source_li, has_equi_conjunct},
  selectivity::{estimate_pred_selectivity, plan_child_li, unwrap_col_slot},
};
use crate::{
  catalog::StatsCatalogSpi,
  ir::{PlanId, PlanNode, PlanRef},
  opt::{
    index::{
      AccessPath, AccessProbe, IndexPredicate, IndexProbe, PredClass, primary_key_col_li,
      select_access_path,
    },
    index_merge::TableMetaLookup,
    join::index_lookup_join_cost,
    pipeline::DEFAULT_POINT_SELECTIVITY,
    splitter::{RuntimeFilterHint, RuntimeFilterKind, conjunct_li},
  },
};

/// FNV-1a 64-bit offset basis for deterministic property hashing.
const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
/// FNV-1a 64-bit prime.
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;
/// Storage page size in bytes.
const PAGE_BYTES: f64 = 16.0 * 1024.0;
/// Sequential page read cost.
const SEQ_PAGE_COST: f64 = 1.0;
/// CPU cost per processed row.
const CPU_ROW_COST: f64 = 0.01;
/// Fixed cost per storage RPC round trip.
const RPC_ROUND_TRIP_COST: f64 = 2.0;
/// Network transfer cost per byte.
const NET_BYTE_COST: f64 = 0.0001;
/// Row handles packed into one batched lookup RPC.
const LOOKUP_BATCH_SIZE: f64 = 256.0;

/// Deterministic hash of a [`RequiredProp`], used as half of the memo key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PropHash(pub u64);

/// Physical property demanded by a parent operator during `find_best_task`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RequiredProp {
  /// Required output ordering columns, in key order.
  pub ordered_col_li: Vec<ColId>,
  /// Whether the required ordering is descending.
  pub desc: bool,
  /// Optional row limit propagated from an enclosing `Limit` / Top-N.
  pub limit: Option<u64>,
  /// Whether the parent prefers coprocessor pushdown when costs tie.
  pub prefer_cop: bool,
}

impl RequiredProp {
  /// Empty physical property imposing no ordering or limit requirement.
  pub fn any() -> Self {
    Self::default()
  }

  /// Computes a deterministic hash independent of process random seeds.
  pub fn prop_hash(&self) -> PropHash {
    let mut state = FNV_OFFSET;
    let feed = |s: &mut u64, byte_li: &[u8]| {
      for &b in byte_li {
        *s ^= u64::from(b);
        *s = s.wrapping_mul(FNV_PRIME);
      }
    };
    feed(
      &mut state,
      &(self.ordered_col_li.len() as u64).to_le_bytes(),
    );
    for col in &self.ordered_col_li {
      feed(&mut state, &col.get().to_le_bytes());
    }
    feed(
      &mut state,
      &[u8::from(self.desc), u8::from(self.prefer_cop)],
    );
    match self.limit {
      Some(lim) => {
        feed(&mut state, &[1]);
        feed(&mut state, &lim.to_le_bytes());
      }
      None => feed(&mut state, &[0]),
    }
    PropHash(state)
  }
}

/// Physical operator kind chosen by `find_best_task`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskKind {
  /// Full base-table scan.
  TableScan,
  /// Covering secondary-index scan without base-table lookup.
  IndexOnly,
  /// Secondary-index scan followed by primary-key lookup.
  IndexLookUp,
  /// Multi-index disjunctive `OR` union scan.
  IndexMerge,
  /// Hash join (may attach a build-side `RuntimeFilterHint`).
  HashJoin,
  /// Order-preserving sort-merge join.
  MergeJoin,
  /// Batched primary-key/index lookup join.
  IndexJoin,
  /// Nested-loop join for non-equi or cross joins.
  NestedLoopJoin,
  /// Pass-through filter.
  Filter,
  /// Pass-through projection.
  Project,
  /// Blocking sort enforcing a required ordering property.
  Sort,
  /// Row limit / offset operator.
  Limit,
  /// Other relational operator.
  Other,
}

/// Costed physical plan decision returned by `find_best_task`.
#[derive(Debug, Clone)]
pub struct BestTask {
  /// Logical plan node identifier.
  pub plan_id: PlanId,
  /// Chosen physical execution strategy.
  pub kind: TaskKind,
  /// Hash of the required physical property this task satisfies.
  pub prop_hash: PropHash,
  /// Estimated output row count.
  pub row_cnt: f64,
  /// Explicit CPU cost component.
  pub cpu_cost: f64,
  /// Explicit sequential/random I/O cost component.
  pub io_cost: f64,
  /// Explicit RPC round-trip and network transfer cost component.
  pub net_cost: f64,
  /// Total minimized cost (`cpu_cost + io_cost + net_cost`).
  pub total_cost: f64,
  /// Optional build-side runtime filter hint for `HashJoin`.
  pub runtime_filter: Option<RuntimeFilterHint>,
  /// Chosen secondary index identifier when `kind` uses a single index.
  pub access_index_id: Option<IndexId>,
  /// Whether output rows satisfy the requested ordering property.
  pub ordered: bool,
}

impl BestTask {
  fn leaf(
    plan_id: PlanId,
    kind: TaskKind,
    prop_hash: PropHash,
    row_cnt: f64,
    (cpu_cost, io_cost, net_cost): (f64, f64, f64),
    ordered: bool,
  ) -> Self {
    Self {
      plan_id,
      kind,
      prop_hash,
      row_cnt,
      cpu_cost,
      io_cost,
      net_cost,
      total_cost: cpu_cost + io_cost + net_cost,
      runtime_filter: None,
      access_index_id: None,
      ordered,
    }
  }
}

/// Memoization table keyed by `(PlanId, PropHash)`, bounded by `O(V * |P|)`.
#[derive(Debug, Default)]
pub struct TaskMemo {
  entry_map: HashMap<(PlanId, PropHash), BestTask>,
  visiting: HashSet<(PlanId, PropHash)>,
  /// Number of memo cache hits recorded.
  pub hit_cnt: usize,
  /// Number of memo cache misses computed.
  pub miss_cnt: usize,
}

impl TaskMemo {
  /// Creates an empty memoization table.
  pub fn new() -> Self {
    Self::default()
  }

  /// Number of distinct `(PlanId, PropHash)` entries stored.
  #[inline]
  pub fn entry_cnt(&self) -> usize {
    self.entry_map.len()
  }

  /// Looks up a previously optimized `(PlanId, PropHash)` entry.
  pub fn get(&self, plan_id: PlanId, prop_hash: PropHash) -> Option<&BestTask> {
    self.entry_map.get(&(plan_id, prop_hash))
  }
}

/// Context passed into [`find_best_task`].
struct TaskCtx<'a, C: TableMetaLookup> {
  plan: &'a PlanRef<'a>,
  stats: &'a dyn StatsCatalogSpi,
  catalog: Option<&'a C>,
  src_memo: HashMap<PlanId, Vec<ColSource>>,
}

/// Finds the lowest-cost physical task for `root` satisfying `required_prop`,
/// memoizing results strictly by `(PlanId, PropHash)` in `memo`.
pub fn find_best_task<C: TableMetaLookup>(
  plan: &PlanRef<'_>,
  root: PlanId,
  required_prop: &RequiredProp,
  stats: &dyn StatsCatalogSpi,
  catalog: Option<&C>,
  memo: &mut TaskMemo,
) -> BestTask {
  let mut ctx = TaskCtx {
    plan,
    stats,
    catalog,
    src_memo: HashMap::new(),
  };
  solve_task(&mut ctx, root, required_prop, memo)
}

fn solve_task<C: TableMetaLookup>(
  ctx: &mut TaskCtx<'_, C>,
  id: PlanId,
  prop: &RequiredProp,
  memo: &mut TaskMemo,
) -> BestTask {
  let prop_hash = prop.prop_hash();
  let key = (id, prop_hash);
  if let Some(cached) = memo.entry_map.get(&key) {
    memo.hit_cnt = memo.hit_cnt.saturating_add(1);
    return cached.clone();
  }
  if !memo.visiting.insert(key) {
    return BestTask::leaf(id, TaskKind::Other, prop_hash, 1.0, (0.1, 0.0, 0.0), false);
  }
  memo.miss_cnt = memo.miss_cnt.saturating_add(1);

  let task = compute_best_task(ctx, id, prop, prop_hash, memo);
  memo.visiting.remove(&key);
  memo.entry_map.insert(key, task.clone());
  task
}

fn compute_best_task<C: TableMetaLookup>(
  ctx: &mut TaskCtx<'_, C>,
  id: PlanId,
  prop: &RequiredProp,
  prop_hash: PropHash,
  memo: &mut TaskMemo,
) -> BestTask {
  let Some(node) = ctx.plan.node(id) else {
    return BestTask::leaf(
      id,
      TaskKind::Other,
      prop_hash,
      1.0,
      (0.0, 0.0, 0.0),
      prop.ordered_col_li.is_empty(),
    );
  };

  match node {
    PlanNode::Scan(scan) => choose_scan_task(ctx, id, scan.table_id, scan.filter, prop, prop_hash),
    PlanNode::IndexScan(scan) => choose_index_scan_task(
      ctx,
      &IndexScanTaskReq {
        id,
        table_id: scan.table_id,
        index_id: scan.index_id,
        index_only: scan.index_only,
        filter: scan.filter,
        prop_hash,
      },
      prop,
    ),
    PlanNode::Join(join) => {
      let req = JoinTaskReq {
        id,
        join_kind: join.kind,
        left: join.left,
        right: join.right,
        on: join.on,
        prop_hash,
      };
      choose_join_task_inner(ctx, &req, prop, memo)
    }
    PlanNode::Filter { input, pred } => {
      let mut child_task = solve_task(ctx, *input, prop, memo);
      let src_li = col_source_li(ctx.plan, *input, &mut ctx.src_memo);
      let sel = estimate_pred_selectivity(ctx.plan, *pred, &src_li, ctx.stats);
      let out_rows = (child_task.row_cnt * sel).max(1.0);
      let filter_cpu = child_task.row_cnt * CPU_ROW_COST;
      child_task.plan_id = id;
      child_task.kind = TaskKind::Filter;
      child_task.row_cnt = out_rows;
      child_task.cpu_cost += filter_cpu;
      child_task.total_cost = child_task.cpu_cost + child_task.io_cost + child_task.net_cost;
      child_task.runtime_filter = None;
      child_task.access_index_id = None;
      child_task
    }
    PlanNode::Project { input, .. } => {
      let mut child_task = solve_task(ctx, *input, prop, memo);
      let proj_cpu = child_task.row_cnt * CPU_ROW_COST * 0.5;
      child_task.plan_id = id;
      child_task.kind = TaskKind::Project;
      child_task.cpu_cost += proj_cpu;
      child_task.total_cost = child_task.cpu_cost + child_task.io_cost + child_task.net_cost;
      child_task.runtime_filter = None;
      child_task.access_index_id = None;
      child_task
    }
    PlanNode::Sort { input, .. } => {
      let unsorted = solve_task(ctx, *input, &RequiredProp::any(), memo);
      let sort_rows = unsorted.row_cnt.max(1.0);
      let sort_cpu = sort_rows * sort_rows.log2().max(1.0) * CPU_ROW_COST;
      let sort_io = (sort_rows * 64.0 / PAGE_BYTES).max(0.0) * 0.25;
      BestTask::leaf(
        id,
        TaskKind::Sort,
        prop_hash,
        sort_rows,
        (
          unsorted.cpu_cost + sort_cpu,
          unsorted.io_cost + sort_io,
          unsorted.net_cost,
        ),
        true,
      )
    }
    PlanNode::Limit { input, limit, .. } => {
      let lim_val = limit
        .and_then(|expr| super::selectivity::const_f64(ctx.plan, expr))
        .filter(|v| v.is_finite() && *v >= 0.0)
        .map(|v| v.floor() as u64);
      let child_prop = RequiredProp {
        ordered_col_li: prop.ordered_col_li.clone(),
        desc: prop.desc,
        limit: lim_val.or(prop.limit),
        prefer_cop: prop.prefer_cop,
      };
      let mut child_task = solve_task(ctx, *input, &child_prop, memo);
      if let Some(lim) = lim_val {
        child_task.row_cnt = child_task.row_cnt.min(lim.max(1) as f64);
      }
      child_task.plan_id = id;
      child_task.kind = TaskKind::Limit;
      child_task.prop_hash = prop_hash;
      child_task.runtime_filter = None;
      child_task.access_index_id = None;
      child_task
    }
    _ => {
      let child_li = plan_child_li(node);
      let (mut cpu, mut io, mut net, mut rows) = (0.1_f64, 0.0_f64, 0.0_f64, 1.0_f64);
      let any_prop = RequiredProp::any();
      for (idx, child) in child_li.into_iter().enumerate() {
        let ct = solve_task(ctx, child, &any_prop, memo);
        cpu += ct.cpu_cost;
        io += ct.io_cost;
        net += ct.net_cost;
        if idx == 0 {
          rows = ct.row_cnt.max(1.0);
        }
      }
      BestTask::leaf(
        id,
        TaskKind::Other,
        prop_hash,
        rows,
        (cpu, io, net),
        prop.ordered_col_li.is_empty(),
      )
    }
  }
}

fn choose_scan_task<C: TableMetaLookup>(
  ctx: &mut TaskCtx<'_, C>,
  id: PlanId,
  table_id: TableId,
  filter: Option<ExprId>,
  prop: &RequiredProp,
  prop_hash: PropHash,
) -> BestTask {
  let src_li = col_source_li(ctx.plan, id, &mut ctx.src_memo);
  let table_rows = ctx.stats.table_row_cnt(table_id).max(1.0);
  let raw_sel = filter.map_or(1.0, |pred| {
    estimate_pred_selectivity(ctx.plan, pred, &src_li, ctx.stats)
  });
  let sel = if let Some(lim) = prop.limit {
    raw_sel.min((lim.max(1) as f64) / table_rows)
  } else {
    raw_sel
  };
  let row_cnt = (table_rows * sel).max(1.0);
  let meta_opt = ctx.catalog.and_then(|c| c.table_meta(table_id));
  let row_width = estimate_scan_width(&src_li, meta_opt);

  // Baseline full table scan cost.
  let seq_pages = (table_rows * row_width / PAGE_BYTES).max(1.0);
  let seq_io = seq_pages * SEQ_PAGE_COST;
  let table_ordered = prop.ordered_col_li.is_empty()
    || meta_opt
      .and_then(primary_key_col_li)
      .is_some_and(|pk| pk.starts_with(&prop.ordered_col_li));
  let seq_sort_cpu = if table_ordered {
    0.0
  } else {
    row_cnt * row_cnt.max(2.0).log2() * CPU_ROW_COST
  };
  let seq_cpu = table_rows * CPU_ROW_COST + seq_sort_cpu;
  let seq_net = RPC_ROUND_TRIP_COST + row_cnt * row_width * NET_BYTE_COST;
  let mut best = BestTask::leaf(
    id,
    TaskKind::TableScan,
    prop_hash,
    row_cnt,
    (seq_cpu, seq_io, seq_net),
    table_ordered,
  );

  if let Some(merge) = ctx.plan.index_merge_of(id) {
    let merge_rows = merge.estimated_row_cnt.max(1.0);
    let merge_io = (merge_rows * row_width / PAGE_BYTES).max(1.0) * SEQ_PAGE_COST;
    let merge_cpu = merge_rows * CPU_ROW_COST;
    let merge_net = (merge.branch_li.len() as f64
      + (merge_rows / LOOKUP_BATCH_SIZE).ceil().max(1.0))
      * RPC_ROUND_TRIP_COST
      + merge_rows * row_width * NET_BYTE_COST;
    let merge_total = merge.estimated_cost.max(merge_io + merge_cpu + merge_net);
    if merge_total < best.total_cost {
      best = BestTask::leaf(
        id,
        TaskKind::IndexMerge,
        prop_hash,
        merge_rows,
        (merge_cpu, merge_io, merge_net),
        prop.ordered_col_li.is_empty(),
      );
      best.total_cost = merge_total;
    }
  }

  let Some(meta) = ctx.catalog.and_then(|c| c.table_meta(table_id)) else {
    return best;
  };
  let pred_li = extract_scan_pred_li(ctx.plan, filter, &src_li);
  let proj_li: Vec<ColId> = src_li
    .iter()
    .filter_map(|s| s.filter(|(tid, _)| *tid == table_id).map(|(_, cid)| cid))
    .collect();
  let lead_corr = pred_li
    .first()
    .and_then(|p| ctx.stats.col_stat(table_id, p.col_id))
    .map_or(0.0, |st| st.correlation);
  let (path, choice_opt, acc_cost) = select_access_path(
    meta,
    &AccessProbe {
      probe: IndexProbe {
        pred_li: &pred_li,
        projection_li: &proj_li,
        order_col_li: &prop.ordered_col_li,
        ..IndexProbe::default()
      },
      table_row_cnt: table_rows,
      selectivity: sel.clamp(0.0, 1.0),
      correlation: lead_corr,
      row_width,
    },
  );
  if let Some(choice) = choice_opt
    && path != AccessPath::TableScan
  {
    let net = if path == AccessPath::IndexOnly {
      RPC_ROUND_TRIP_COST + acc_cost.row_cnt * 16.0 * NET_BYTE_COST
    } else {
      let lookup_rounds = (acc_cost.row_cnt / LOOKUP_BATCH_SIZE).ceil().max(1.0);
      (1.0 + lookup_rounds) * RPC_ROUND_TRIP_COST + acc_cost.row_cnt * row_width * NET_BYTE_COST
    };
    let io = (acc_cost.io_cost - net).max(0.0);
    let ordered = prop.ordered_col_li.is_empty() || choice.ordered;
    let sort_penalty = if ordered {
      0.0
    } else {
      acc_cost.row_cnt * acc_cost.row_cnt.max(2.0).log2() * CPU_ROW_COST
    };
    let total = acc_cost.total_cost + sort_penalty;
    if total < best.total_cost {
      let kind = match path {
        AccessPath::IndexOnly => TaskKind::IndexOnly,
        AccessPath::IndexLookUp => TaskKind::IndexLookUp,
        AccessPath::IndexMerge => TaskKind::IndexMerge,
        AccessPath::TableScan => TaskKind::TableScan,
      };
      best = BestTask::leaf(
        id,
        kind,
        prop_hash,
        acc_cost.row_cnt,
        (acc_cost.cpu_cost + sort_penalty, io, net),
        ordered,
      );
      best.total_cost = total;
      best.access_index_id = Some(choice.index.index_id);
    }
  }

  best
}

struct IndexScanTaskReq {
  id: PlanId,
  table_id: TableId,
  index_id: IndexId,
  index_only: bool,
  filter: Option<ExprId>,
  prop_hash: PropHash,
}

fn choose_index_scan_task<C: TableMetaLookup>(
  ctx: &mut TaskCtx<'_, C>,
  req: &IndexScanTaskReq,
  prop: &RequiredProp,
) -> BestTask {
  let table_rows = ctx.stats.table_row_cnt(req.table_id).max(1.0);
  let src_li = col_source_li(ctx.plan, req.id, &mut ctx.src_memo);
  let sel = req.filter.map_or(DEFAULT_POINT_SELECTIVITY, |pred| {
    estimate_pred_selectivity(ctx.plan, pred, &src_li, ctx.stats)
  });
  let row_cnt = (table_rows * sel).max(1.0);
  let row_width = estimate_scan_width(
    &src_li,
    ctx.catalog.and_then(|c| c.table_meta(req.table_id)),
  );
  let entry_bytes = 16.0_f64;
  let io = (row_cnt * entry_bytes / PAGE_BYTES).max(1.0) * SEQ_PAGE_COST
    + if req.index_only {
      0.0
    } else {
      (row_cnt * row_width / PAGE_BYTES).max(1.0) * 5.0
    };
  let cpu = row_cnt * CPU_ROW_COST * if req.index_only { 1.0 } else { 2.0 };
  let net = if req.index_only {
    RPC_ROUND_TRIP_COST + row_cnt * entry_bytes * NET_BYTE_COST
  } else {
    (1.0 + (row_cnt / LOOKUP_BATCH_SIZE).ceil().max(1.0)) * RPC_ROUND_TRIP_COST
      + row_cnt * row_width * NET_BYTE_COST
  };
  let mut task = BestTask::leaf(
    req.id,
    if req.index_only {
      TaskKind::IndexOnly
    } else {
      TaskKind::IndexLookUp
    },
    req.prop_hash,
    row_cnt,
    (cpu, io, net),
    prop.ordered_col_li.is_empty(),
  );
  task.access_index_id = Some(req.index_id);
  task
}

struct JoinTaskReq {
  id: PlanId,
  join_kind: JoinKind,
  left: PlanId,
  right: PlanId,
  on: Option<ExprId>,
  prop_hash: PropHash,
}

fn choose_join_task_inner<C: TableMetaLookup>(
  ctx: &mut TaskCtx<'_, C>,
  req: &JoinTaskReq,
  prop: &RequiredProp,
  memo: &mut TaskMemo,
) -> BestTask {
  let any_prop = RequiredProp::any();
  let left_task = solve_task(ctx, req.left, &any_prop, memo);
  let right_task = solve_task(ctx, req.right, &any_prop, memo);
  let left_src_li = col_source_li(ctx.plan, req.left, &mut ctx.src_memo);
  let right_src_li = col_source_li(ctx.plan, req.right, &mut ctx.src_memo);
  let sel = req.on.map_or(1.0, |on| {
    super::selectivity::estimate_join_on_selectivity(
      ctx.plan,
      on,
      &left_src_li,
      &right_src_li,
      ctx.stats,
    )
  });
  let base_rows = (left_task.row_cnt * right_task.row_cnt * sel).max(1.0);
  let out_rows = match req.join_kind {
    JoinKind::Inner | JoinKind::Cross => base_rows,
    JoinKind::Left => base_rows.max(left_task.row_cnt),
    JoinKind::Right => base_rows.max(right_task.row_cnt),
    JoinKind::Full => base_rows.max(left_task.row_cnt + right_task.row_cnt),
    JoinKind::Semi | JoinKind::AntiSemi => base_rows.min(left_task.row_cnt).max(1.0),
    JoinKind::LeftOuterSemi | JoinKind::AntiLeftOuterSemi => left_task.row_cnt,
  };
  let equi = req
    .on
    .is_some_and(|on| has_equi_conjunct(ctx.plan, on, left_src_li.len()));

  let base_cpu = left_task.cpu_cost + right_task.cpu_cost;
  let base_io = left_task.io_cost + right_task.io_cost;
  let base_net = left_task.net_cost + right_task.net_cost;

  if !equi {
    let nlj_cpu = left_task.row_cnt * right_task.row_cnt * CPU_ROW_COST;
    return BestTask::leaf(
      req.id,
      TaskKind::NestedLoopJoin,
      req.prop_hash,
      out_rows,
      (base_cpu + nlj_cpu, base_io, base_net),
      prop.ordered_col_li.is_empty(),
    );
  }

  // Candidate 1: HashJoin with build-side RuntimeFilterHint.
  let (build_rows, probe_rows) = (
    left_task.row_cnt.min(right_task.row_cnt),
    left_task.row_cnt.max(right_task.row_cnt),
  );
  let hj_cpu = (build_rows + probe_rows + out_rows) * CPU_ROW_COST;
  let mut best = BestTask::leaf(
    req.id,
    TaskKind::HashJoin,
    req.prop_hash,
    out_rows,
    (base_cpu + hj_cpu, base_io, base_net),
    false,
  );
  best.runtime_filter = Some(RuntimeFilterHint {
    kind: RuntimeFilterKind::HashJoinBuild,
    sql_type: SqlType::Int8,
    has_null: false,
    collation_is_binary: true,
    build_row_cnt: build_rows.max(0.0) as u64,
    filter: None,
  });

  // Candidate 2: MergeJoin only when both equi-join keys have native physical order.
  if let Some(on) = req.on
    && let Some(((lt, lc), (rt, rc))) =
      extract_equi_join_key_cols(ctx.plan, on, &left_src_li, &right_src_li)
    && has_native_order_for_col(ctx.catalog, lt, lc)
    && has_native_order_for_col(ctx.catalog, rt, rc)
  {
    let l_prop = RequiredProp {
      ordered_col_li: vec![lc],
      ..RequiredProp::any()
    };
    let r_prop = RequiredProp {
      ordered_col_li: vec![rc],
      ..RequiredProp::any()
    };
    let lo = solve_task(ctx, req.left, &l_prop, memo);
    let ro = solve_task(ctx, req.right, &r_prop, memo);
    let mj_cpu = (probe_rows + out_rows) * CPU_ROW_COST;
    let mj_total =
      lo.cpu_cost + ro.cpu_cost + mj_cpu + lo.io_cost + ro.io_cost + lo.net_cost + ro.net_cost;
    if lo.ordered && ro.ordered && mj_total < best.total_cost {
      best = BestTask::leaf(
        req.id,
        TaskKind::MergeJoin,
        req.prop_hash,
        out_rows,
        (
          lo.cpu_cost + ro.cpu_cost + mj_cpu,
          lo.io_cost + ro.io_cost,
          lo.net_cost + ro.net_cost,
        ),
        true,
      );
    }
  }

  // Candidate 3: IndexJoin when right child is a single PK lookup target and
  // the batched RPC + random I/O lookup cost beats HashJoin/MergeJoin.
  if let Some(meta) = single_scan_table_meta(ctx.plan, req.right, ctx.catalog)
    && primary_key_col_li(meta).is_some()
  {
    let inner_rows = right_task.row_cnt.max(1.0);
    let idx_raw = index_lookup_join_cost(left_task.row_cnt, inner_rows, sel);
    let idx_cpu = left_task.row_cnt * CPU_ROW_COST;
    let idx_net = (left_task.row_cnt / LOOKUP_BATCH_SIZE).ceil().max(1.0) * RPC_ROUND_TRIP_COST;
    let idx_io = (idx_raw * CPU_ROW_COST - idx_cpu).max(0.0);
    let idx_total = left_task.total_cost + idx_cpu + idx_io + idx_net;
    if idx_total < best.total_cost {
      best = BestTask::leaf(
        req.id,
        TaskKind::IndexJoin,
        req.prop_hash,
        out_rows,
        (
          left_task.cpu_cost + idx_cpu,
          left_task.io_cost + idx_io,
          left_task.net_cost + idx_net,
        ),
        left_task.ordered && prop.ordered_col_li.is_empty(),
      );
    }
  }

  best
}

type EquiKeyPair = ((TableId, ColId), (TableId, ColId));

fn extract_equi_join_key_cols(
  plan: &PlanRef<'_>,
  on: ExprId,
  left_src_li: &[ColSource],
  right_src_li: &[ColSource],
) -> Option<EquiKeyPair> {
  let lw = left_src_li.len();
  for conj in conjunct_li(plan, on) {
    let Some(ExprNode::Binary {
      op: BinaryOp::Eq,
      left,
      right,
    }) = plan.expr.node(conj)
    else {
      continue;
    };
    let (Some((ls, _)), Some((rs, _))) =
      (unwrap_col_slot(plan, *left), unwrap_col_slot(plan, *right))
    else {
      continue;
    };
    if ls < lw && rs >= lw {
      return Some((left_src_li[ls]?, right_src_li[rs - lw]?));
    }
    if rs < lw && ls >= lw {
      return Some((left_src_li[rs]?, right_src_li[ls - lw]?));
    }
  }
  None
}

fn has_native_order_for_col<C: TableMetaLookup>(
  catalog: Option<&C>,
  tid: TableId,
  cid: ColId,
) -> bool {
  let Some(meta) = catalog.and_then(|c| c.table_meta(tid)) else {
    return false;
  };
  primary_key_col_li(meta).is_some_and(|pk| pk.first() == Some(&cid))
    || meta
      .index_li
      .iter()
      .any(|idx| idx.is_btree() && idx.key_col_li.first() == Some(&cid))
}

fn single_scan_table_meta<'a, C: TableMetaLookup>(
  plan: &PlanRef<'_>,
  id: PlanId,
  catalog: Option<&'a C>,
) -> Option<&'a TableMeta> {
  let PlanNode::Scan(scan) = plan.node(id)? else {
    return None;
  };
  catalog?.table_meta(scan.table_id)
}

fn extract_scan_pred_li(
  plan: &PlanRef<'_>,
  filter: Option<ExprId>,
  src_li: &[ColSource],
) -> Vec<IndexPredicate> {
  let Some(expr) = filter else {
    return Vec::new();
  };
  let mut out = Vec::new();
  for conj in conjunct_li(plan, expr) {
    let Some(ExprNode::Binary { op, left, right }) = plan.expr.node(conj) else {
      continue;
    };
    let class = match op {
      BinaryOp::Eq => PredClass::Eq,
      BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge => PredClass::Range,
      _ => continue,
    };
    let slot_opt = unwrap_col_slot(plan, *left).or_else(|| unwrap_col_slot(plan, *right));
    if let Some((slot, _)) = slot_opt
      && let Some(Some((_, col_id))) = src_li.get(slot)
    {
      out.push(IndexPredicate {
        col_id: *col_id,
        class,
      });
    }
  }
  out
}

fn estimate_scan_width(src_li: &[ColSource], meta: Option<&TableMeta>) -> f64 {
  let Some(meta) = meta else {
    return (src_li.len().max(1) as f64) * 8.0;
  };
  let mut width = 0.0_f64;
  for src in src_li {
    let Some((_, col_id)) = src else {
      width += 8.0;
      continue;
    };
    let ty = meta.column(*col_id).map_or(SqlType::Int8, |c| c.pg_type);
    width += match ty {
      SqlType::Bool | SqlType::Int1 | SqlType::Uint1 => 1.0,
      SqlType::Int2 | SqlType::Uint2 => 2.0,
      SqlType::Int4 | SqlType::Uint4 | SqlType::Float4 | SqlType::Date | SqlType::Oid => 4.0,
      SqlType::Int8
      | SqlType::Uint8
      | SqlType::Float8
      | SqlType::Timestamp
      | SqlType::TimestampTz
      | SqlType::Time => 8.0,
      SqlType::Int128 | SqlType::Uint128 | SqlType::Uuid => 16.0,
      _ => 32.0,
    };
  }
  width.max(8.0)
}
