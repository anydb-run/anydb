use anydb_base::{ColId, IndexId, TableId, TierPolicy};
use anydb_gen::{
  ExplainOption, NamedExplain, RelationName, ReplicaReadMode, RuntimeExplain, ScanExplain, explain,
};
use anydb_plan::{
  JoinNode, PlanIr, PlanNode, ScanNode,
  opt::{
    JoinKindPlan, PlanCost, PushdownSplitter, ReplicaRead as PlanReplicaRead, ScanRuntimeStat,
    SplitterCtx,
  },
};
use anydb_sql_dialect::PgDialect;
use anydb_sql_ir::JoinKind;
use sonic_rs::{JsonContainerTrait, JsonValueTrait};

use super::{explain_option, sample_plan};

#[test]
fn index_scan_label_and_relation_are_emitted() {
  let mut plan = PlanIr::new();
  let node = plan
    .push_node(PlanNode::IndexScan(Box::new(anydb_plan::IndexScanNode {
      table_id: TableId::new(2),
      index_id: IndexId::new(3),
      schema_sig: 1,
      col_li: 0..0,
      key_slot: Some(0),
      sys_col_li: Vec::new(),
      index_only: true,
      filter: None,
      tier_policy: TierPolicy::HOT_ONLY,
      order_li: Vec::new(),
    })))
    .expect("node");
  let plan = plan.with_root(node);
  let name_src = NamedExplain::default()
    .with_relation(TableId::new(2), RelationName::new("public", "orders"))
    .with_index(IndexId::new(3), "orders_pkey");
  let text = explain(
    &plan.as_ref(),
    &explain_option(&[("format", "json")]),
    &name_src,
    &(),
    None,
  )
  .expect("index explain");
  assert!(text.contains("Index Only Scan"));
  assert!(text.contains("orders_pkey"));
}

#[test]
fn unsupported_option_reports_0a000() {
  for name in ["settings", "wal", "verbose", "generic_plan"] {
    let err = ExplainOption::from_option_li([(name, "true")]).expect_err("unsupported option");
    assert_eq!(err.sqlstate(), "0A000");
    assert_eq!(err.to_diag_for::<PgDialect>().code, "0A000");
  }
}

#[test]
fn cbo_cost_and_physical_join_are_rendered() {
  let mut plan = PlanIr::new();
  let scan = |plan: &mut PlanIr, table_id: u64| {
    plan
      .push_node(PlanNode::Scan(Box::new(ScanNode {
        table_id: TableId::new(table_id),
        schema_sig: 1,
        col_li: 0..0,
        key_slot: Some(0),
        sys_col_li: Vec::new(),
        filter: None,
        tier_policy: TierPolicy::HOT_ONLY,
        order_li: Vec::new(),
      })))
      .expect("scan")
  };
  let left = scan(&mut plan, 1);
  let right = scan(&mut plan, 2);
  let join = plan
    .push_node(PlanNode::Join(JoinNode {
      kind: JoinKind::Inner,
      left,
      right,
      on: None,
    }))
    .expect("join");
  let plan = plan.with_root(join);
  let leaf_cost = PlanCost {
    row_cnt: 100.0,
    self_cost: 10.0,
    total_cost: 110.0,
    cpu_cost: 4.0,
    io_cost: 6.0,
    net_cost: 0.0,
    width: 16.0,
  };
  let join_cost = PlanCost {
    row_cnt: 40.0,
    self_cost: 20.0,
    total_cost: 240.0,
    cpu_cost: 10.0,
    io_cost: 10.0,
    net_cost: 0.0,
    width: 32.0,
  };
  let stat_src = RuntimeExplain::default()
    .with_cost(left, leaf_cost)
    .with_cost(right, leaf_cost)
    .with_cost(join, join_cost)
    .with_join_kind(join, JoinKindPlan::HashJoin);
  let text = explain(
    &plan.as_ref(),
    &explain_option(&[("format", "text")]),
    &(),
    &stat_src,
    None,
  )
  .expect("text explain");
  assert!(text.contains("Hash Join"));
  assert!(text.contains("cost=220.00..240.00 rows=40 width=32"));
  let json = explain(
    &plan.as_ref(),
    &explain_option(&[("format", "json")]),
    &(),
    &stat_src,
    None,
  )
  .expect("json explain");
  assert!(json.contains("\"Startup Cost\": "));
  assert!(json.contains("\"Total Cost\": "));
  assert!(json.contains("\"Node Type\": \"Hash Join\""));
}

#[test]
fn render_depth_limit_reports_program_limit() {
  let mut plan = PlanIr::new();
  let mut input = plan.push_node(PlanNode::SingleRow).expect("single row");
  for _ in 0..300 {
    input = plan
      .push_node(PlanNode::Limit {
        input,
        limit: None,
        offset: None,
        ties: None,
      })
      .expect("limit");
  }
  let plan = plan.with_root(input);
  for format in ["text", "json"] {
    let err = explain(
      &plan.as_ref(),
      &explain_option(&[("format", format)]),
      &(),
      &(),
      None,
    )
    .expect_err("depth limit");
    assert_eq!(err.sqlstate(), "54000");
  }
}

#[test]
fn iterative_explain_renders_max_allowed_depth_and_sibling_reuse() {
  let mut plan = PlanIr::new();
  let mut input = plan.push_node(PlanNode::SingleRow).expect("single row");
  for _ in 0..250 {
    input = plan
      .push_node(PlanNode::Limit {
        input,
        limit: None,
        offset: None,
        ties: None,
      })
      .expect("limit");
  }
  let deep = plan.clone().with_root(input);
  let text = explain(
    &deep.as_ref(),
    &explain_option(&[("format", "text")]),
    &(),
    &(),
    None,
  )
  .expect("text depth 251");
  assert!(text.contains("Result"));
  let json = explain(
    &deep.as_ref(),
    &explain_option(&[("format", "json")]),
    &(),
    &(),
    None,
  )
  .expect("json depth 251");
  let trimmed = json.trim();
  assert!(trimmed.starts_with('[') && trimmed.ends_with(']'));
  assert_eq!(trimmed.matches("\"Node Type\"").count(), 251);
  assert_eq!(trimmed.matches('{').count(), trimmed.matches('}').count());
  assert_eq!(trimmed.matches('[').count(), trimmed.matches(']').count());

  // Reusing the same subtree across two join branches must clear `active[idx]`
  // after the left branch finishes so the right branch renders normally.
  let mut shared_plan = PlanIr::new();
  let mut branch = shared_plan
    .push_node(PlanNode::SingleRow)
    .expect("single row");
  for _ in 0..40 {
    branch = shared_plan
      .push_node(PlanNode::Limit {
        input: branch,
        limit: None,
        offset: None,
        ties: None,
      })
      .expect("limit");
  }
  let join = shared_plan
    .push_node(PlanNode::Join(JoinNode {
      kind: JoinKind::Inner,
      left: branch,
      right: branch,
      on: None,
    }))
    .expect("join");
  let shared = shared_plan.with_root(join);
  let text = explain(
    &shared.as_ref(),
    &explain_option(&[("format", "text")]),
    &(),
    &(),
    None,
  )
  .expect("shared text");
  assert!(!text.contains("recursive reference"));
  let json = explain(
    &shared.as_ref(),
    &explain_option(&[("format", "json")]),
    &(),
    &(),
    None,
  )
  .expect("shared json");
  let parsed: sonic_rs::Value = sonic_rs::from_str(&json).expect("valid shared json");
  let entries = parsed.as_array().expect("shared json array");
  assert_eq!(entries.len(), 1);
  assert_eq!(
    entries[0]
      .get("Plan")
      .and_then(|plan| plan.get("Node Type"))
      .and_then(|v| v.as_str()),
    Some("Join")
  );
}

#[test]
fn scan_explain_maps_read_strategy_and_exec_detail() {
  let mut plan = PlanIr::new();
  let node = plan
    .push_node(PlanNode::Scan(Box::new(ScanNode {
      table_id: TableId::new(1),
      schema_sig: 1,
      col_li: 0..0,
      key_slot: Some(0),
      sys_col_li: Vec::new(),
      filter: None,
      tier_policy: TierPolicy::HOT_ONLY,
      order_li: Vec::new(),
    })))
    .expect("scan");
  let plan = plan.with_root(node);
  let plan_ref = plan.as_ref();
  let ctx = SplitterCtx {
    replica_read: PlanReplicaRead::Follower,
    busy_threshold_ms: 5,
    rc_check_ts: true,
    paging_size: 128,
    ..SplitterCtx::default()
  };
  let push = PushdownSplitter::<PgDialect>::new(plan_ref, ctx)
    .split(plan.root())
    .expect("split");
  let stat = ScanRuntimeStat {
    region_cnt: 3,
    cpu_us: 77,
    rc_check_ts: 4_200,
    ..ScanRuntimeStat::default()
  };
  let scan = ScanExplain::from_pushdown(&push, Some(&stat));
  assert_eq!(scan.replica_read.mode, ReplicaReadMode::Follower);
  assert_eq!(scan.replica_read.busy_threshold_ms, 5);
  assert_eq!(scan.rc_check_ts, 4_200);
  assert_eq!(scan.exec.cpu_us, 77);
  assert_eq!(scan.paging.first_batch_row, 128);
  assert_eq!(scan.paging.max_batch_row, 128);
}

#[test]
fn missing_cbo_cost_omits_cost_field() {
  let plan = sample_plan();
  let text = explain(
    &plan.as_ref(),
    &explain_option(&[("format", "text")]),
    &(),
    &(),
    None,
  )
  .expect("text explain");
  assert!(!text.contains("cost="));
  assert!(!text.contains("rows="));
}

#[test]
fn index_merge_renders_in_text_and_json_explain() {
  let mut plan = PlanIr::new();
  let scan = plan
    .push_node(PlanNode::Scan(Box::new(ScanNode {
      table_id: TableId::new(2),
      schema_sig: 1,
      col_li: 0..0,
      key_slot: Some(0),
      sys_col_li: Vec::new(),
      filter: None,
      tier_policy: TierPolicy::HOT_ONLY,
      order_li: Vec::new(),
    })))
    .expect("scan");
  plan.push_index_merge(
    scan,
    anydb_plan::IndexMergePlan {
      table_id: TableId::new(2),
      branch_li: vec![
        anydb_plan::IndexMergeBranch {
          index_id: Some(IndexId::new(10)),
          key_col_li: vec![ColId::new(2)],
          filter: None,
          range_li: Vec::new(),
          selectivity: 0.01,
        },
        anydb_plan::IndexMergeBranch {
          index_id: None,
          key_col_li: vec![ColId::new(1)],
          filter: None,
          range_li: Vec::new(),
          selectivity: 0.01,
        },
      ],
      estimated_row_cnt: 20.0,
      estimated_cost: 5.0,
    },
  );
  let plan = plan.with_root(scan);
  let name_src = NamedExplain::default()
    .with_relation(TableId::new(2), RelationName::new("public", "orders"))
    .with_index(IndexId::new(10), "idx_orders_a");

  let text = explain(
    &plan.as_ref(),
    &explain_option(&[("format", "text")]),
    &name_src,
    &(),
    None,
  )
  .expect("text index merge explain");
  assert!(
    text.contains("Index Merge on orders using idx_orders_a, PRIMARY"),
    "{text}"
  );

  let json = explain(
    &plan.as_ref(),
    &explain_option(&[("format", "json")]),
    &name_src,
    &(),
    None,
  )
  .expect("json index merge explain");
  assert!(json.contains("\"Node Type\": \"Index Merge\""), "{json}");
  assert!(json.contains("\"Merge Method\": \"Union\""), "{json}");
  assert!(json.contains("\"idx_orders_a\""), "{json}");
  assert!(json.contains("\"PRIMARY\""), "{json}");
}

#[test]
fn empty_scan_pushdown_is_omitted_from_text_and_json() {
  let plan = sample_plan();
  let empty_scan = ScanExplain::default();
  for fmt in ["text", "json"] {
    let rendered = explain(
      &plan.as_ref(),
      &explain_option(&[("scan", "true"), ("format", fmt)]),
      &(),
      &(),
      Some(&empty_scan),
    )
    .expect("explain");
    assert!(!rendered.contains("ScanPushdown"), "{fmt}: {rendered}");
  }
}
