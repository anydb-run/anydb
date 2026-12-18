//! Wire encoding and decoding of DAG executor trees.

use super::*;

/// Rebuilds one executor node from the wire encoding.
pub(super) fn decode_executor(
  root: &mut Option<ExecNode>,
  executor: tipb::Executor,
) -> KvResult<ExecNode> {
  let take_child = |root: &mut Option<ExecNode>| -> KvResult<Box<ExecNode>> {
    root
      .take()
      .map(Box::new)
      .ok_or(KvError::Coprocessor("dag executor chain has no child"))
  };
  match executor.tp {
    value if value == ExecType::TypeTableScan as i32 => {
      if root.is_some() {
        return Err(KvError::Coprocessor("duplicate scan executor"));
      }
      let scan = executor
        .tbl_scan
        .ok_or(KvError::Coprocessor("dag table scan payload missing"))?;
      Ok(ExecNode::TableScan {
        table_id: scan.table_id,
        column_li: scan.column_li,
        desc: scan.desc,
        primary_col_id_li: scan.primary_column_id_li,
        range_li: scan.range_li,
      })
    }
    value if value == ExecType::TypeIndexScan as i32 => {
      if root.is_some() {
        return Err(KvError::Coprocessor("duplicate scan executor"));
      }
      let scan = executor
        .idx_scan
        .ok_or(KvError::Coprocessor("dag index scan payload missing"))?;
      Ok(ExecNode::IndexScan {
        table_id: scan.table_id,
        index_id: scan.index_id,
        column_li: scan.column_li,
        desc: scan.desc,
        unique: scan.unique,
        primary_col_id_li: scan.primary_column_id_li,
      })
    }
    value if value == ExecType::TypeSelection as i32 => {
      let exec = executor
        .selection
        .ok_or(KvError::Coprocessor("dag selection payload missing"))?;
      Ok(ExecNode::Selection {
        condition_li: exec.condition_li,
        child: take_child(root)?,
      })
    }
    value if value == ExecType::TypeProjection as i32 => {
      let exec = executor
        .projection
        .ok_or(KvError::Coprocessor("dag projection payload missing"))?;
      Ok(ExecNode::Projection {
        expr_li: exec.expr_li,
        child: take_child(root)?,
      })
    }
    value
      if value == ExecType::TypeAggregation as i32 || value == ExecType::TypeStreamAgg as i32 =>
    {
      let exec = executor
        .aggregation
        .ok_or(KvError::Coprocessor("dag aggregation payload missing"))?;
      Ok(ExecNode::Aggregation {
        group_by_li: exec.group_by_li,
        agg_func_li: exec.agg_func_li,
        streamed: exec.streamed,
        child: take_child(root)?,
      })
    }
    value if value == ExecType::TypeTopN as i32 => {
      let exec = executor
        .top_n
        .ok_or(KvError::Coprocessor("dag top-n payload missing"))?;
      Ok(ExecNode::TopN {
        order_by_li: exec.order_by_li,
        limit: exec.limit,
        partition_by_li: exec.partition_by_li,
        child: take_child(root)?,
      })
    }
    value if value == ExecType::TypeLimit as i32 => {
      let exec = executor
        .limit
        .ok_or(KvError::Coprocessor("dag limit payload missing"))?;
      Ok(ExecNode::Limit {
        limit: exec.limit,
        partition_by_li: exec.partition_by_li,
        child: take_child(root)?,
      })
    }
    _ => Err(KvError::Coprocessor("unsupported dag executor")),
  }
}

/// Appends the linear chain bottom-up: the scan first, the root last.
pub(super) fn flatten_node(node: &ExecNode, out: &mut Vec<tipb::Executor>) {
  match node {
    ExecNode::TableScan { .. } | ExecNode::IndexScan { .. } => out.push(encode_node(node)),
    ExecNode::Selection { child, .. }
    | ExecNode::Projection { child, .. }
    | ExecNode::Aggregation { child, .. }
    | ExecNode::TopN { child, .. }
    | ExecNode::Limit { child, .. } => {
      flatten_node(child, out);
      out.push(encode_node(node));
    }
  }
}

/// Visits every node of a plan.
pub(super) fn node_has(node: &ExecNode, pred: &impl Fn(&ExecNode) -> bool) -> bool {
  if pred(node) {
    return true;
  }
  match node {
    ExecNode::TableScan { .. } | ExecNode::IndexScan { .. } => false,
    ExecNode::Selection { child, .. }
    | ExecNode::Projection { child, .. }
    | ExecNode::Aggregation { child, .. }
    | ExecNode::TopN { child, .. }
    | ExecNode::Limit { child, .. } => node_has(child, pred),
  }
}

/// Encodes one executor node.
fn encode_node(node: &ExecNode) -> tipb::Executor {
  match node {
    ExecNode::TableScan {
      table_id,
      column_li,
      desc,
      primary_col_id_li,
      range_li,
    } => tipb::Executor {
      tp: ExecType::TypeTableScan as i32,
      tbl_scan: Some(Box::new(tipb::TableScan {
        table_id: *table_id,
        column_li: column_li.clone(),
        desc: *desc,
        primary_column_id_li: primary_col_id_li.clone(),
        range_li: range_li.clone(),
        ..Default::default()
      })),
      ..Default::default()
    },
    ExecNode::IndexScan {
      table_id,
      index_id,
      column_li,
      desc,
      unique,
      primary_col_id_li,
    } => tipb::Executor {
      tp: ExecType::TypeIndexScan as i32,
      idx_scan: Some(Box::new(tipb::IndexScan {
        table_id: *table_id,
        index_id: *index_id,
        column_li: column_li.clone(),
        desc: *desc,
        unique: *unique,
        primary_column_id_li: primary_col_id_li.clone(),
      })),
      ..Default::default()
    },
    ExecNode::Selection { condition_li, .. } => tipb::Executor {
      tp: ExecType::TypeSelection as i32,
      selection: Some(Box::new(tipb::Selection {
        condition_li: condition_li.clone(),
        child: None,
        ..Default::default()
      })),
      ..Default::default()
    },
    ExecNode::Projection { expr_li, .. } => tipb::Executor {
      tp: ExecType::TypeProjection as i32,
      projection: Some(Box::new(tipb::Projection {
        expr_li: expr_li.clone(),
        child: None,
        ..Default::default()
      })),
      ..Default::default()
    },
    ExecNode::Aggregation {
      group_by_li,
      agg_func_li,
      streamed,
      ..
    } => tipb::Executor {
      tp: if *streamed {
        ExecType::TypeStreamAgg as i32
      } else {
        ExecType::TypeAggregation as i32
      },
      aggregation: Some(Box::new(tipb::Aggregation {
        group_by_li: group_by_li.clone(),
        agg_func_li: agg_func_li.clone(),
        streamed: *streamed,
        child: None,
        ..Default::default()
      })),
      ..Default::default()
    },
    ExecNode::TopN {
      order_by_li,
      limit,
      partition_by_li,
      ..
    } => tipb::Executor {
      tp: ExecType::TypeTopN as i32,
      top_n: Some(Box::new(tipb::TopN {
        order_by_li: order_by_li.clone(),
        limit: *limit,
        partition_by_li: partition_by_li.clone(),
        child: None,
      })),
      ..Default::default()
    },
    ExecNode::Limit {
      limit,
      partition_by_li,
      ..
    } => tipb::Executor {
      tp: ExecType::TypeLimit as i32,
      limit: Some(Box::new(tipb::Limit {
        limit: *limit,
        partition_by_li: partition_by_li.clone(),
        child: None,
      })),
      ..Default::default()
    },
  }
}
