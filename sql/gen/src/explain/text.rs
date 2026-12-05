//! Plain-text `EXPLAIN` rendering.

use core::fmt::Write;

use anydb_plan::{PlanId, PlanNode};

use super::{
  View, conflict_resolution,
  cost::{child_iter, node_type, relation_of},
  dag::TiKvDag,
  name::ExplainName,
  option::SerializeMode,
  stat::ExplainStat,
};

pub(super) fn render<N: ExplainName, S: ExplainStat>(
  view: &View<'_, '_, N, S>,
  root: PlanId,
) -> String {
  let mut out = String::with_capacity(256);
  let mut active = vec![false; view.plan.node_li.len()];
  write_node(view, root, 0, &mut active, &mut out);
  if view.option.tikv
    && let Some(dag) = view.dag
  {
    write_dag(dag, &mut out);
  }
  if view.option.memory {
    let (used, allocated) = view.stat_src.planning_memory_kb();
    let _ = write!(
      out,
      "Planning:\n  Memory: used={used}kB allocated={allocated}kB\n"
    );
  }
  if view.option.summary {
    let planning = view.stat_src.planning_ms().unwrap_or(0.0);
    let _ = writeln!(out, "Planning Time: {planning:.3} ms");
  }
  if view.option.analyze && view.option.summary {
    let execution = view
      .stat_src
      .execution_ms()
      .unwrap_or_else(|| view.stat_src.node(root).total_ms);
    let _ = writeln!(out, "Execution Time: {execution:.3} ms");
  }
  if let Some(mode) = view.option.serialize {
    let (byte, ms) = view.stat_src.serialization().unwrap_or((0, 0.0));
    let _ = writeln!(
      out,
      "Serialization: output={byte}B format={} time={ms:.3} ms",
      serialize_label(mode)
    );
  }
  out
}

fn write_node<N: ExplainName, S: ExplainStat>(
  view: &View<'_, '_, N, S>,
  id: PlanId,
  depth: usize,
  active: &mut [bool],
  out: &mut String,
) {
  let index = id.index();
  if active.get(index).copied().unwrap_or(false) {
    write_indent(out, depth, true);
    out.push_str("WorkTable Scan (recursive reference)\n");
    return;
  }
  if let Some(slot) = active.get_mut(index) {
    *slot = true;
  }
  let label = node_type(view.plan, id);
  write_indent(out, depth, depth != 0);
  out.push_str(label);
  if let Some(name) = relation_of(view.plan, id, view.name_src) {
    out.push_str(" on ");
    out.push_str(&name.name);
  }
  if let Some(PlanNode::IndexScan(scan)) = view.plan.node(id)
    && let Some(index_name) = view.name_src.index_name(scan.index_id)
  {
    out.push_str(" using ");
    out.push_str(index_name);
  }
  if let Some(PlanNode::Insert(insert)) = view.plan.node(id)
    && let Some(conflict) = &insert.on_conflict
  {
    let _ = write!(
      out,
      " (conflict resolution={})",
      conflict_resolution(&conflict.action)
    );
  }
  if view.option.cost
    && let Some(cost) = view.cost
  {
    let cost = cost.get(id);
    let _ = write!(
      out,
      "  (cost={:.2}..{:.2} rows={:.0} width={:.0})",
      finite(cost.startup),
      finite(cost.total),
      finite(cost.row_cnt),
      finite(cost.width)
    );
  }
  if view.option.analyze {
    let stat = view.stat_src.node(id);
    if view.option.timing {
      let _ = write!(
        out,
        " (actual time={:.3}..{:.3} rows={} loops={})",
        finite(stat.startup_ms),
        finite(stat.total_ms),
        stat.row_cnt,
        stat.loop_cnt.max(1)
      );
    } else {
      let _ = write!(
        out,
        " (actual rows={} loops={})",
        stat.row_cnt,
        stat.loop_cnt.max(1)
      );
    }
    if view.option.buffer {
      out.push('\n');
      write_indent(out, depth, false);
      let _ = write!(
        out,
        "  Buffers: shared hit={} read={} local hit={} temp read={}",
        stat.shared_hit, stat.shared_read, stat.local_hit, stat.temp_read
      );
    }
    if view.option.memory {
      out.push('\n');
      write_indent(out, depth, false);
      let _ = write!(
        out,
        "  Memory Used: {}kB allocated={}kB",
        stat.memory_kb, stat.memory_alloc_kb
      );
    }
  }
  out.push('\n');
  for child in child_iter(view.plan, id) {
    write_node(view, child, depth + 1, active, out);
  }
  if let Some(slot) = active.get_mut(index) {
    *slot = false;
  }
}

fn write_indent(out: &mut String, depth: usize, arrow: bool) {
  for _ in 0..depth {
    out.push_str("  ");
  }
  if arrow {
    out.push_str("->  ");
  }
}

fn write_dag(dag: &TiKvDag, out: &mut String) {
  let _ = writeln!(
    out,
    "TiKvCoprocessorDAG (regions={} buckets={} buckets_ver={})",
    dag.region_cnt, dag.bucket_cnt, dag.bucket_ver
  );
  for op in &dag.operator_li {
    out.push_str("  -> ");
    out.push_str(&op.op);
    for (key, value) in &op.detail_li {
      let _ = write!(out, " {key}={value}");
    }
    out.push('\n');
  }
  for range in &dag.range_li {
    let _ = writeln!(
      out,
      "  KeyRange table_id={} scope_id={} [{}, {})",
      range.table_id, range.scope_id, range.start_key, range.end_key
    );
  }
  let _ = writeln!(
    out,
    "  CopCache hit={} miss={} read_bytes={} write_bytes={}",
    dag.cop_cache.hit, dag.cop_cache.miss, dag.cop_cache.read_byte, dag.cop_cache.write_byte
  );
  let _ = writeln!(
    out,
    "  ReplicaRead mode={} busy_threshold_ms={} follower_read={}",
    dag.replica_read.mode.keyword(),
    dag.replica_read.busy_threshold_ms,
    dag.replica_read.follower_read
  );
  let _ = writeln!(out, "  RcCheckTs read_ts={}", dag.rc_check_ts);
  let _ = writeln!(
    out,
    "  Paging round={} first_batch_rows={} max_batch_rows={}",
    dag.paging.round, dag.paging.first_batch_row, dag.paging.max_batch_row
  );
  let _ = writeln!(
    out,
    "  ScanDetailV2 rocksdb_block_cache_hit_count={} processed_versions={}",
    dag.scan_detail.rocksdb_block_cache_hit_count, dag.scan_detail.processed_version_cnt
  );
  let _ = writeln!(
    out,
    "  LockResolver resolve_lock_ms={} resolved_lock_cnt={}",
    dag.lock_resolver.resolve_lock_ms, dag.lock_resolver.resolved_lock_cnt
  );
  let _ = writeln!(
    out,
    "  ExecDetailsV2 request_cnt={} total_ms={} process_ms={}",
    dag.rpc.request_cnt, dag.rpc.total_ms, dag.rpc.process_ms
  );
}

const fn serialize_label(mode: SerializeMode) -> &'static str {
  match mode {
    SerializeMode::Text => "text",
    SerializeMode::Binary => "binary",
  }
}

fn finite(value: f64) -> f64 {
  if value.is_finite() { value } else { 0.0 }
}
