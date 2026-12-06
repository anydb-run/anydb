//! Plain-text `EXPLAIN` rendering.

use core::fmt::Write;

use anydb_plan::{PlanId, PlanNode};

use super::{
  MAX_RENDER_DEPTH, View, conflict_resolution,
  cost::{child_iter, node_type, relation_of},
  dag::TiKvDag,
  name::ExplainName,
  option::SerializeMode,
  stat::ExplainStat,
};
use crate::{
  error::{Error, Result},
  writer::{FloatText, IntText},
};

pub(super) fn render<N: ExplainName, S: ExplainStat>(
  view: &View<'_, '_, N, S>,
  root: PlanId,
) -> Result<String> {
  let mut out = String::with_capacity(256);
  let mut active = vec![false; view.plan.node_li.len()];
  write_node(view, root, 0, &mut active, &mut out)?;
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
  Ok(out)
}

fn write_node<N: ExplainName, S: ExplainStat>(
  view: &View<'_, '_, N, S>,
  id: PlanId,
  depth: usize,
  active: &mut [bool],
  out: &mut String,
) -> Result<()> {
  if depth >= MAX_RENDER_DEPTH {
    return Err(Error::PlanDepthLimit {
      limit: MAX_RENDER_DEPTH,
    });
  }
  let index = id.index();
  if active.get(index).copied().unwrap_or(false) {
    write_indent(out, depth, true);
    out.push_str("WorkTable Scan (recursive reference)\n");
    return Ok(());
  }
  if let Some(slot) = active.get_mut(index) {
    *slot = true;
  }
  let label = node_type(view.plan, id, view.stat_src.join_kind(id));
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
    && let Some(cost) = view.stat_src.cost(id)
  {
    let startup = (cost.total_cost - cost.self_cost).max(0.0);
    let _ = write!(
      out,
      "  (cost={:.2}..{:.2} rows={:.0} width={:.0})",
      FloatText(startup),
      FloatText(cost.total_cost),
      FloatText(cost.row_cnt),
      FloatText(cost.width)
    );
  }
  if view.option.analyze {
    let stat = view.stat_src.node(id);
    if view.option.timing {
      let _ = write!(
        out,
        " (actual time={:.3}..{:.3} rows={} loops={})",
        FloatText(stat.startup_ms),
        FloatText(stat.total_ms),
        IntText(stat.row_cnt),
        IntText(stat.loop_cnt.max(1))
      );
    } else {
      let _ = write!(
        out,
        " (actual rows={} loops={})",
        IntText(stat.row_cnt),
        IntText(stat.loop_cnt.max(1))
      );
    }
    if view.option.buffer {
      out.push('\n');
      write_indent(out, depth, false);
      let _ = write!(
        out,
        "  Buffers: shared hit={} read={} local hit={} temp read={}",
        IntText(stat.shared_hit),
        IntText(stat.shared_read),
        IntText(stat.local_hit),
        IntText(stat.temp_read)
      );
    }
    if view.option.memory {
      out.push('\n');
      write_indent(out, depth, false);
      let _ = write!(
        out,
        "  Memory Used: {}kB allocated={}kB",
        IntText(stat.memory_kb),
        IntText(stat.memory_alloc_kb)
      );
    }
  }
  out.push('\n');
  for child in child_iter(view.plan, id) {
    write_node(view, child, depth + 1, active, out)?;
  }
  if let Some(slot) = active.get_mut(index) {
    *slot = false;
  }
  Ok(())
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
    IntText(dag.region_cnt),
    IntText(dag.bucket_cnt),
    IntText(dag.bucket_ver)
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
      IntText(range.table_id),
      IntText(range.scope_id),
      range.start_key,
      range.end_key
    );
  }
  let _ = writeln!(
    out,
    "  CopCache hit={} miss={} read_bytes={} write_bytes={}",
    IntText(dag.cop_cache.hit),
    IntText(dag.cop_cache.miss),
    IntText(dag.cop_cache.read_byte),
    IntText(dag.cop_cache.write_byte)
  );
  let _ = writeln!(
    out,
    "  ReplicaRead mode={} busy_threshold_ms={} follower_read={}",
    dag.replica_read.mode.keyword(),
    IntText(dag.replica_read.busy_threshold_ms),
    IntText(dag.replica_read.follower_read)
  );
  let _ = writeln!(out, "  RcCheckTs read_ts={}", IntText(dag.rc_check_ts));
  let _ = writeln!(
    out,
    "  Paging round={} first_batch_rows={} max_batch_rows={}",
    IntText(dag.paging.round),
    IntText(dag.paging.first_batch_row),
    IntText(dag.paging.max_batch_row)
  );
  let _ = writeln!(
    out,
    "  ScanDetailV2 rocksdb_block_cache_hit_count={} processed_versions={}",
    IntText(dag.scan_detail.rocksdb_block_cache_hit_count),
    IntText(dag.scan_detail.processed_version_cnt)
  );
  let _ = writeln!(
    out,
    "  LockResolver resolve_lock_ms={} resolved_lock_cnt={}",
    IntText(dag.lock_resolver.resolve_lock_ms),
    IntText(dag.lock_resolver.resolved_lock_cnt)
  );
  let _ = writeln!(
    out,
    "  ExecDetailsV2 request_cnt={} total_ms={} process_ms={} cpu_us={}",
    IntText(dag.rpc.request_cnt),
    IntText(dag.rpc.total_ms),
    IntText(dag.rpc.process_ms),
    IntText(dag.rpc.cpu_us)
  );
}

const fn serialize_label(mode: SerializeMode) -> &'static str {
  match mode {
    SerializeMode::Text => "text",
    SerializeMode::Binary => "binary",
  }
}
