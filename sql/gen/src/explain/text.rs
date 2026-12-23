//! Plain-text `EXPLAIN` rendering.

use core::fmt::Write;

use anydb_plan::{PlanId, PlanNode};

use super::{
  MAX_RENDER_DEPTH, View, conflict_resolution,
  cost::{ChildIter, child_iter, node_type, relation_of},
  name::ExplainName,
  scan::ScanExplain,
  serialize_label,
  stat::ExplainStat,
};
use crate::{
  error::{Error, Result},
  writer::{FloatText, IntText},
};

struct ExplainTextFrame<'a> {
  index: usize,
  depth: usize,
  child_li: ChildIter<'a>,
}

pub(super) fn render<N: ExplainName, S: ExplainStat>(
  view: &View<'_, '_, N, S>,
  root: PlanId,
) -> Result<String> {
  let mut out = String::with_capacity(256);
  let mut active = vec![false; view.plan.node_li.len()];
  write_node(view, root, &mut active, &mut out)?;
  if view.option.scan
    && let Some(scan) = view.scan
    && !scan.is_empty()
  {
    write_scan(scan, &mut out);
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
  root: PlanId,
  active: &mut [bool],
  out: &mut String,
) -> Result<()> {
  let mut stack = Vec::new();
  enter_text_node(view, root, 0, active, out, &mut stack)?;
  while let Some(frame) = stack.last_mut() {
    if let Some(child) = frame.child_li.next() {
      let child_depth = frame.depth + 1;
      enter_text_node(view, child, child_depth, active, out, &mut stack)?;
    } else {
      let index = frame.index;
      stack.pop();
      if let Some(slot) = active.get_mut(index) {
        *slot = false;
      }
    }
  }
  Ok(())
}

fn enter_text_node<'a, N: ExplainName, S: ExplainStat>(
  view: &'a View<'_, '_, N, S>,
  id: PlanId,
  depth: usize,
  active: &mut [bool],
  out: &mut String,
  stack: &mut Vec<ExplainTextFrame<'a>>,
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
  if let Some(merge) = view.plan.index_merge_of(id) {
    out.push_str(" using ");
    for (idx, branch) in merge.branch_li.iter().enumerate() {
      if idx > 0 {
        out.push_str(", ");
      }
      match branch.index_id {
        Some(index_id) => {
          if let Some(index_name) = view.name_src.index_name(index_id) {
            out.push_str(index_name);
          } else {
            let _ = write!(out, "index_{}", index_id.get());
          }
        }
        None => out.push_str("PRIMARY"),
      }
    }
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
  stack.push(ExplainTextFrame {
    index,
    depth,
    child_li: child_iter(view.plan, id),
  });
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

fn write_scan(scan: &ScanExplain, out: &mut String) {
  if scan.is_empty() {
    return;
  }
  let _ = writeln!(
    out,
    "ScanPushdown (regions={} buckets={} buckets_ver={})",
    IntText(scan.region_cnt),
    IntText(scan.bucket_cnt),
    IntText(scan.bucket_ver)
  );
  for op in &scan.operator_li {
    out.push_str("  -> ");
    out.push_str(&op.op);
    for (key, value) in &op.detail_li {
      let _ = write!(out, " {key}={value}");
    }
    out.push('\n');
  }
  for range in &scan.range_li {
    let _ = writeln!(
      out,
      "  KeyRange table_id={} [{}, {})",
      IntText(range.table_id),
      range.start_key,
      range.end_key
    );
  }
  let _ = writeln!(
    out,
    "  ScanCache hit={} miss={} read_bytes={} write_bytes={}",
    IntText(scan.scan_cache.hit),
    IntText(scan.scan_cache.miss),
    IntText(scan.scan_cache.read_byte),
    IntText(scan.scan_cache.write_byte)
  );
  let _ = writeln!(
    out,
    "  ReplicaRead mode={} busy_threshold_ms={} follower_read={}",
    scan.replica_read.mode.keyword(),
    IntText(scan.replica_read.busy_threshold_ms),
    IntText(scan.replica_read.follower_read)
  );
  let _ = writeln!(out, "  RcCheckTs read_ts={}", IntText(scan.rc_check_ts));
  let _ = writeln!(
    out,
    "  Paging round={} first_batch_rows={} max_batch_rows={}",
    IntText(scan.paging.round),
    IntText(scan.paging.first_batch_row),
    IntText(scan.paging.max_batch_row)
  );
  let _ = writeln!(
    out,
    "  ScanDetail block_cache_hit_cnt={} processed_versions={}",
    IntText(scan.scan_detail.block_cache_hit_cnt),
    IntText(scan.scan_detail.processed_version_cnt)
  );
  let _ = writeln!(
    out,
    "  LockResolver resolve_lock_ms={} resolved_lock_cnt={}",
    IntText(scan.lock_resolver.resolve_lock_ms),
    IntText(scan.lock_resolver.resolved_lock_cnt)
  );
  let _ = writeln!(
    out,
    "  ExecStats request_cnt={} total_ms={} process_ms={} cpu_us={}",
    IntText(scan.exec.request_cnt),
    IntText(scan.exec.total_ms),
    IntText(scan.exec.process_ms),
    IntText(scan.exec.cpu_us)
  );
}
