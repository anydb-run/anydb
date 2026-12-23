//! PostgreSQL JSON `EXPLAIN` rendering.

use core::{fmt::Write, iter::Peekable};

use anydb_plan::{PlanId, PlanNode};

use super::{
  MAX_RENDER_DEPTH, View, conflict_lock_strength, conflict_resolution,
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

struct ExplainJsonFrame<'a> {
  index: usize,
  depth: usize,
  child_li: Peekable<ChildIter<'a>>,
  first_child: bool,
}

pub(super) fn render<N: ExplainName, S: ExplainStat>(
  view: &View<'_, '_, N, S>,
  root: PlanId,
) -> Result<String> {
  let mut out = String::with_capacity(512);
  let mut active = vec![false; view.plan.node_li.len()];
  out.push_str("[\n  {\n    \"Plan\": ");
  write_node(view, root, &mut active, &mut out)?;
  if view.option.memory {
    let (used, allocated) = view.stat_src.planning_memory_kb();
    let _ = write!(
      out,
      ",\n    \"Planning\": {{ \"Memory Used\": {used}, \"Memory Allocated\": {allocated} }}"
    );
  }
  if view.option.summary {
    let planning = view.stat_src.planning_ms().unwrap_or(0.0);
    let _ = write!(out, ",\n    \"Planning Time\": ");
    write_json_f64(planning, &mut out);
  }
  if view.option.analyze {
    out.push_str(",\n    \"Triggers\": []");
    if let Some(mode) = view.option.serialize {
      let (byte, ms) = view.stat_src.serialization().unwrap_or((0, 0.0));
      let _ = write!(
        out,
        ",\n    \"Serialization\": {{ \"Format\": \"{}\", \"Output Volume\": {}, \"Time\": ",
        serialize_label(mode),
        byte
      );
      write_json_f64(ms, &mut out);
      out.push_str(" }");
    }
    if view.option.summary {
      let execution = view
        .stat_src
        .execution_ms()
        .unwrap_or_else(|| view.stat_src.node(root).total_ms);
      out.push_str(",\n    \"Execution Time\": ");
      write_json_f64(execution, &mut out);
    }
  }
  out.push_str("\n  }\n]\n");
  Ok(out)
}

fn write_node<N: ExplainName, S: ExplainStat>(
  view: &View<'_, '_, N, S>,
  root: PlanId,
  active: &mut [bool],
  out: &mut String,
) -> Result<()> {
  let mut stack = Vec::new();
  enter_json_node(view, root, 0, active, out, &mut stack)?;
  while let Some(frame) = stack.last_mut() {
    if let Some(child) = frame.child_li.next() {
      if !frame.first_child {
        out.push_str(", ");
      }
      frame.first_child = false;
      let child_depth = frame.depth + 1;
      enter_json_node(view, child, child_depth, active, out, &mut stack)?;
    } else {
      out.push_str("]}");
      let index = frame.index;
      stack.pop();
      if let Some(slot) = active.get_mut(index) {
        *slot = false;
      }
    }
  }
  Ok(())
}

fn enter_json_node<'a, N: ExplainName, S: ExplainStat>(
  view: &'a View<'_, '_, N, S>,
  id: PlanId,
  depth: usize,
  active: &mut [bool],
  out: &mut String,
  stack: &mut Vec<ExplainJsonFrame<'a>>,
) -> Result<()> {
  if depth >= MAX_RENDER_DEPTH {
    return Err(Error::PlanDepthLimit {
      limit: MAX_RENDER_DEPTH,
    });
  }
  let index = id.index();
  if active.get(index).copied().unwrap_or(false) {
    out.push_str("{ \"Node Type\": \"WorkTable Scan\" }");
    return Ok(());
  }
  if let Some(slot) = active.get_mut(index) {
    *slot = true;
  }
  let label = node_type(view.plan, id, view.stat_src.join_kind(id));
  out.push_str("{ \"Node Type\": ");
  write_json_string(label, out);
  if let Some(name) = relation_of(view.plan, id, view.name_src) {
    out.push_str(", \"Relation Name\": ");
    write_json_string(&name.name, out);
    out.push_str(", \"Schema\": ");
    write_json_string(&name.schema, out);
    out.push_str(", \"Alias\": ");
    write_json_string(&name.alias, out);
  }
  if let Some(PlanNode::Insert(insert)) = view.plan.node(id)
    && let Some(conflict) = &insert.on_conflict
  {
    let _ = write!(
      out,
      ", \"Conflict Resolution\": \"{}\"",
      conflict_resolution(&conflict.action)
    );
    if let Some(strength) = conflict_lock_strength(&conflict.action) {
      let _ = write!(out, ", \"Conflict Lock Strength\": \"{strength}\"");
    }
  }
  if let Some(PlanNode::IndexScan(scan)) = view.plan.node(id)
    && let Some(index_name) = view.name_src.index_name(scan.index_id)
  {
    out.push_str(", \"Index Name\": ");
    write_json_string(index_name, out);
  }
  if let Some(merge) = view.plan.index_merge_of(id) {
    out.push_str(", \"Merge Method\": \"Union\", \"Index Names\": [");
    for (idx, branch) in merge.branch_li.iter().enumerate() {
      if idx > 0 {
        out.push_str(", ");
      }
      match branch.index_id {
        Some(index_id) => {
          if let Some(index_name) = view.name_src.index_name(index_id) {
            write_json_string(index_name, out);
          } else {
            let _ = write!(out, "\"index_{}\"", index_id.get());
          }
        }
        None => write_json_string("PRIMARY", out),
      }
    }
    out.push(']');
  }
  if view.option.cost
    && let Some(cost) = view.stat_src.cost(id)
  {
    out.push_str(", \"Startup Cost\": ");
    write_json_f64((cost.total_cost - cost.self_cost).max(0.0), out);
    out.push_str(", \"Total Cost\": ");
    write_json_f64(cost.total_cost, out);
    out.push_str(", \"Plan Rows\": ");
    write_json_f64(cost.row_cnt, out);
    out.push_str(", \"Plan Width\": ");
    write_json_f64(cost.width, out);
  }
  if view.option.analyze {
    let stat = view.stat_src.node(id);
    if view.option.timing {
      out.push_str(", \"Actual Startup Time\": ");
      write_json_f64(stat.startup_ms, out);
      out.push_str(", \"Actual Total Time\": ");
      write_json_f64(stat.total_ms, out);
    }
    let _ = write!(
      out,
      ", \"Actual Rows\": {}, \"Actual Loops\": {}",
      IntText(stat.row_cnt),
      IntText(stat.loop_cnt.max(1))
    );
    if view.option.buffer {
      let _ = write!(
        out,
        ", \"Shared Hit Blocks\": {}, \"Shared Read Blocks\": {}, \"Local Hit Blocks\": {}, \"Temp Read Blocks\": {}",
        IntText(stat.shared_hit),
        IntText(stat.shared_read),
        IntText(stat.local_hit),
        IntText(stat.temp_read)
      );
    }
    if view.option.memory {
      let _ = write!(
        out,
        ", \"Memory Used\": {}, \"Memory Allocated\": {}",
        IntText(stat.memory_kb),
        IntText(stat.memory_alloc_kb)
      );
    }
  }
  // Attach the whole-plan scan summary once, at the root, instead of
  // duplicating it on every node.
  if depth == 0
    && view.option.scan
    && let Some(scan) = view.scan
    && !scan.is_empty()
  {
    out.push_str(", \"ScanPushdown\": ");
    write_scan(scan, out);
  }
  let mut child_li = child_iter(view.plan, id).peekable();
  if child_li.peek().is_some() {
    out.push_str(", \"Plans\": [");
    stack.push(ExplainJsonFrame {
      index,
      depth,
      child_li,
      first_child: true,
    });
  } else {
    out.push('}');
    if let Some(slot) = active.get_mut(index) {
      *slot = false;
    }
  }
  Ok(())
}

fn write_scan(scan: &ScanExplain, out: &mut String) {
  out.push_str("{ \"Operators\": [");
  for (index, op) in scan.operator_li.iter().enumerate() {
    if index != 0 {
      out.push_str(", ");
    }
    out.push_str("{ \"Operator\": ");
    write_json_string(&op.op, out);
    for (key, value) in &op.detail_li {
      out.push_str(", ");
      write_json_string(key, out);
      out.push_str(": ");
      write_json_string(value, out);
    }
    out.push('}');
  }
  out.push_str("], ");
  let _ = write!(
    out,
    "\"Region Count\": {}, \"Bucket Count\": {}, \"Buckets Version\": {}, ",
    IntText(scan.region_cnt),
    IntText(scan.bucket_cnt),
    IntText(scan.bucket_ver)
  );
  out.push_str("\"KeyRanges\": [");
  for (index, range) in scan.range_li.iter().enumerate() {
    if index != 0 {
      out.push_str(", ");
    }
    let _ = write!(
      out,
      "{{ \"TableId\": {}, \"StartKey\": ",
      IntText(range.table_id)
    );
    write_json_string(&range.start_key, out);
    out.push_str(", \"EndKey\": ");
    write_json_string(&range.end_key, out);
    out.push_str(" }");
  }
  out.push_str("], ");
  let _ = write!(
    out,
    "\"ScanCache\": {{ \"Hit\": {}, \"Miss\": {}, \"Evict\": {}, \"ReadBytes\": {}, \"WriteBytes\": {} }}, ",
    IntText(scan.scan_cache.hit),
    IntText(scan.scan_cache.miss),
    IntText(scan.scan_cache.evict),
    IntText(scan.scan_cache.read_byte),
    IntText(scan.scan_cache.write_byte)
  );
  let _ = write!(
    out,
    "\"ReplicaRead\": {{ \"Mode\": \"{}\", \"BusyThresholdMs\": {}, \"Follower read\": {}, \"Leader read\": {} }}, ",
    scan.replica_read.mode.keyword(),
    IntText(scan.replica_read.busy_threshold_ms),
    IntText(scan.replica_read.follower_read),
    IntText(scan.replica_read.leader_read)
  );
  let _ = write!(
    out,
    "\"RcCheckTs\": {{ \"ReadTs\": {} }}, ",
    IntText(scan.rc_check_ts)
  );
  let _ = write!(
    out,
    "\"Paging\": {{ \"Round\": {}, \"FirstBatchRows\": {}, \"MaxBatchRows\": {} }}, ",
    IntText(scan.paging.round),
    IntText(scan.paging.first_batch_row),
    IntText(scan.paging.max_batch_row)
  );
  let _ = write!(
    out,
    "\"ScanDetail\": {{ \"block_cache_hit_cnt\": {}, \"processed_versions\": {}, \"processed_delete_versions\": {}, \"bytes_read\": {}, \"key_scanned\": {} }}, ",
    IntText(scan.scan_detail.block_cache_hit_cnt),
    IntText(scan.scan_detail.processed_version_cnt),
    IntText(scan.scan_detail.processed_delete_version_cnt),
    IntText(scan.scan_detail.byte_read),
    IntText(scan.scan_detail.key_scanned)
  );
  let _ = write!(
    out,
    "\"LockResolver\": {{ \"ResolveLockMs\": {}, \"ResolvedLockCount\": {} }}, ",
    IntText(scan.lock_resolver.resolve_lock_ms),
    IntText(scan.lock_resolver.resolved_lock_cnt)
  );
  let _ = write!(
    out,
    "\"ExecStats\": {{ \"RequestCount\": {}, \"TotalMs\": {}, \"ProcessMs\": {}, \"CpuUs\": {} }} }}",
    IntText(scan.exec.request_cnt),
    IntText(scan.exec.total_ms),
    IntText(scan.exec.process_ms),
    IntText(scan.exec.cpu_us)
  );
}

/// Appends a JSON string literal with RFC 8259 escaping.
fn write_json_string(text: &str, out: &mut String) {
  out.push('"');
  let mut start = 0usize;
  for (index, ch) in text.char_indices() {
    match ch {
      '"' | '\\' | '\n' | '\r' | '\t' => {
        out.push_str(&text[start..index]);
        match ch {
          '"' => out.push_str("\\\""),
          '\\' => out.push_str("\\\\"),
          '\n' => out.push_str("\\n"),
          '\r' => out.push_str("\\r"),
          _ => out.push_str("\\t"),
        }
        start = index + ch.len_utf8();
      }
      ch if (ch as u32) < 0x20 => {
        out.push_str(&text[start..index]);
        let _ = write!(out, "\\u{:04x}", ch as u32);
        start = index + ch.len_utf8();
      }
      _ => {}
    }
  }
  out.push_str(&text[start..]);
  out.push('"');
}

/// Writes one finite JSON number; non-finite estimates become zero.
fn write_json_f64(value: f64, out: &mut String) {
  let _ = write!(out, "{}", FloatText(value));
}
