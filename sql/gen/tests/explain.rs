//! `EXPLAIN` text/JSON schema tests, including pgAdmin 4 compatibility.

use anydb_base::{ColId, IndexId, LockStrength, PrivFlag, SqlType, TableId, TierPolicy};
use anydb_expr::ExprId;
use anydb_gen::{
  ExecStat, ExplainOption, LockResolver, NamedExplain, NodeStat, Paging, RelationName, ReplicaRead,
  ReplicaReadMode, RuntimeExplain, ScanCache, ScanDetail, ScanExplain, ScanOperator, explain,
};
use anydb_plan::{
  ConflictAction, JoinNode, PlanId, PlanIr, PlanNode, ScanNode,
  opt::{
    JoinKindPlan, PlanCost, PushdownSplitter, ReplicaRead as PlanReplicaRead, ScanRuntimeStat,
    SplitterCtx,
  },
};
use anydb_sql_dialect::PgDialect;
use anydb_sql_ir::JoinKind;
use sonic_rs::{JsonContainerTrait, JsonValueTrait};

fn explain_option(pair_li: &[(&str, &str)]) -> ExplainOption {
  let owned_li: Vec<(String, String)> = pair_li
    .iter()
    .map(|(name, value)| (String::from(*name), String::from(*value)))
    .collect();
  ExplainOption::from_option_li(owned_li).expect("valid explain option list")
}

fn sample_plan() -> PlanIr {
  let mut plan = PlanIr::new();
  let scan = plan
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
    .expect("scan node");
  let filter = plan
    .push_node(PlanNode::Filter {
      input: scan,
      pred: ExprId(0),
    })
    .expect("filter node");
  let sort = plan
    .push_node(PlanNode::Sort {
      input: filter,
      key_li: 0..0,
    })
    .expect("sort node");
  let root = plan
    .push_node(PlanNode::Limit {
      input: sort,
      limit: None,
      offset: None,
      ties: None,
    })
    .expect("limit node");
  plan.with_root(root)
}

#[test]
fn explain_renders_semi_and_anti_semi_joins() {
  for (kind, needle) in [
    (JoinKind::Semi, "SemiJoin"),
    (JoinKind::AntiSemi, "AntiSemiJoin"),
    (JoinKind::LeftOuterSemi, "LeftOuterSemiJoin"),
    (JoinKind::AntiLeftOuterSemi, "AntiLeftOuterSemiJoin"),
  ] {
    let mut plan = PlanIr::new();
    let left = plan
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
      .expect("left scan");
    let right = plan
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
      .expect("right scan");
    let root = plan
      .push_node(PlanNode::Join(JoinNode {
        kind,
        left,
        right,
        on: None,
      }))
      .expect("join node");
    let plan = plan.with_root(root);
    let text = explain(
      &plan.as_ref(),
      &explain_option(&[("format", "text")]),
      &(),
      &(),
      None,
    )
    .expect("explain text");
    assert!(text.contains(needle), "expected {needle} in:\n{text}");
  }
}

#[test]
fn json_output_uses_pg_field_name_for_pgadmin() {
  let plan = sample_plan();
  let plan_ref = plan.as_ref();
  let name_src =
    NamedExplain::default().with_relation(TableId::new(1), RelationName::new("public", "orders"));
  let stat_src = RuntimeExplain::default().with_node(
    PlanId(0),
    NodeStat {
      startup_ms: 0.01,
      total_ms: 0.02,
      row_cnt: 3,
      loop_cnt: 1,
      shared_hit: 4,
      shared_read: 1,
      ..NodeStat::default()
    },
  );
  let text = explain(
    &plan_ref,
    &explain_option(&[
      ("analyze", "true"),
      ("buffers", "true"),
      ("memory", "true"),
      ("serialize", "text"),
      ("format", "json"),
    ]),
    &name_src,
    &stat_src,
    None,
  )
  .expect("explain json");
  let value: sonic_rs::Value = sonic_rs::from_str(&text).expect("valid json");
  let entry = value
    .as_array()
    .and_then(|entry_li| entry_li.first())
    .expect("array entry");
  let plan_json = entry.get("Plan").expect("Plan key");
  assert_eq!(
    plan_json.get("Node Type").and_then(|v| v.as_str()),
    Some("Limit")
  );
  assert!(entry.get("Planning Time").is_some());
  assert!(entry.get("Execution Time").is_some());
  assert!(entry.get("Planning").is_some());
  assert!(entry.get("Serialization").is_some());
  assert!(text.contains("Shared Hit Blocks"));
  assert!(text.contains("Actual Total Time"));
  assert!(text.contains("Memory Used"));
}

#[test]
fn explain_without_analyze_has_no_actual_field() {
  let plan = sample_plan();
  let cost = PlanCost {
    row_cnt: 3.0,
    self_cost: 1.0,
    total_cost: 2.0,
    cpu_cost: 0.5,
    io_cost: 0.5,
    net_cost: 0.0,
    width: 8.0,
  };
  let stat_src = RuntimeExplain::default().with_cost(plan.root(), cost);
  let text = explain(
    &plan.as_ref(),
    &explain_option(&[("format", "json")]),
    &(),
    &stat_src,
    None,
  )
  .expect("explain json");
  assert!(!text.contains("Actual Total Time"));
  assert!(!text.contains("Execution Time"));
  // The JSON form reports the planner estimate under `Plan.Plan Rows`.
  assert!(text.contains("\"Plan Rows\""));
}

#[test]
fn scan_pushdown_is_attached_and_rendered() {
  let plan = sample_plan();
  let plan_ref = plan.as_ref();
  let mut scan = PushdownSplitter::<PgDialect>::new(plan_ref, SplitterCtx::default())
    .split(plan_ref.root)
    .map_or_else(
      |_| ScanExplain::default(),
      |push| ScanExplain::from_pushdown(&push, None),
    );
  scan
    .operator_li
    .push(ScanOperator::new("TypeTopN").with_detail("partition_by", "org_id"));
  scan.region_cnt = 3;
  scan.bucket_cnt = 12;
  scan.bucket_ver = 9;
  scan.scan_cache = ScanCache {
    hit: 5,
    miss: 1,
    ..ScanCache::default()
  };
  scan.replica_read = ReplicaRead {
    mode: ReplicaReadMode::Mixed,
    busy_threshold_ms: 2,
    follower_read: 4,
    leader_read: 4,
  };
  scan.rc_check_ts = 4_200;
  scan.paging = Paging {
    round: 2,
    first_batch_row: 1024,
    max_batch_row: 4096,
  };
  scan.scan_detail = ScanDetail {
    block_cache_hit_cnt: 8,
    processed_version_cnt: 64,
    ..ScanDetail::default()
  };
  scan.lock_resolver = LockResolver {
    resolve_lock_ms: 3,
    resolved_lock_cnt: 1,
  };
  scan.exec = ExecStat {
    request_cnt: 2,
    total_ms: 5,
    process_ms: 4,
    cpu_us: 9,
  };
  let text = explain(
    &plan_ref,
    &explain_option(&[("analyze", "true"), ("scan", "true"), ("format", "json")]),
    &(),
    &(),
    Some(&scan),
  )
  .expect("scan explain");
  let value: sonic_rs::Value = sonic_rs::from_str(&text).expect("valid json");
  let plan_json = value
    .as_array()
    .and_then(|entry_li| entry_li.first())
    .and_then(|entry| entry.get("Plan"))
    .expect("plan");
  let scan_json = plan_json.get("ScanPushdown").expect("scan pushdown");
  assert!(scan_json.get("Operators").is_some());
  assert!(text.contains("ScanPushdown"));
  assert!(text.contains("TableScan"));
  assert!(text.contains("partition_by"));
  assert!(text.contains("block_cache_hit_cnt"));
  assert!(text.contains("processed_versions"));
  assert!(text.contains("LockResolver"));
  assert!(text.contains("ExecStats"));
}

#[test]
fn insert_conflict_select_is_annotated() {
  let mut plan = PlanIr::new();
  let node = plan
    .push_node(PlanNode::Insert(Box::new(anydb_plan::InsertNode {
      table_id: TableId::new(1),
      schema_sig: 1,
      col_li: 0..0,
      source_plan: None,
      source_li: 0..0,
      row_len: 0,
      check: None,
      returning_li: 0..0,
      returning_into_li: Vec::new(),
      returning_old_new: None,
      deferred_auto_id_li: Vec::new(),
      on_conflict: Some(anydb_plan::OnConflictPlan {
        target_li: 0..0,
        arbiter_index_li: Vec::new(),
        where_clause: None,
        using_filter: None,
        check: None,
        action: ConflictAction::Select {
          lock_mode: Some(LockStrength::KeyShare),
          where_clause: None,
        },
        required_priv: PrivFlag::INSERT,
      }),
      sys_col_li: Vec::new(),
      fk_li: 0..0,
    })))
    .expect("insert node");
  let plan = plan.with_root(node);
  let text = explain(
    &plan.as_ref(),
    &explain_option(&[("analyze", "true"), ("format", "json")]),
    &(),
    &(),
    None,
  )
  .expect("explain insert");
  assert!(text.contains("\"Conflict Resolution\": \"SELECT FOR KEY SHARE\""));
  assert!(text.contains("\"Conflict Lock Strength\": \"KEY SHARE\""));
}

#[test]
fn invalid_option_combination_reports_22023() {
  let pair_li = vec![
    (String::from("timing"), String::from("true")),
    (String::from("format"), String::from("json")),
  ];
  let err = ExplainOption::from_option_li(pair_li).expect_err("timing requires analyze");
  assert_eq!(err.sqlstate(), "22023");
  let err = ExplainOption::from_option_li([
    (String::from("analyze"), String::from("true")),
    (String::from("generic_plan"), String::from("true")),
  ])
  .expect_err("generic plan is unsupported");
  assert_eq!(err.sqlstate(), "0A000");
}

#[test]
fn xml_and_yaml_format_report_0a000() {
  let plan = sample_plan();
  for format in ["xml", "yaml"] {
    let err = explain(
      &plan.as_ref(),
      &explain_option(&[("format", format)]),
      &(),
      &(),
      None,
    )
    .expect_err("unsupported format");
    assert_eq!(err.sqlstate(), "0A000");
  }
}

#[test]
fn analyze_defaults_to_summary_and_emits_planning_time() {
  let option = explain_option(&[("analyze", "true"), ("format", "json")]);
  assert!(option.summary);
  let plan = sample_plan();
  let text = explain(&plan.as_ref(), &option, &(), &(), None).expect("json");
  assert!(text.contains("Planning Time"));
}

#[test]
fn summary_off_suppresses_planning_and_execution_time() {
  let plan = sample_plan();
  let text = explain(
    &plan.as_ref(),
    &explain_option(&[
      ("analyze", "true"),
      ("summary", "false"),
      ("format", "json"),
    ]),
    &(),
    &(),
    None,
  )
  .expect("json");
  assert!(!text.contains("Planning Time"));
  assert!(!text.contains("Execution Time"));
}

#[test]
fn scan_pushdown_is_bottom_up_and_range_is_real() {
  use anydb_expr::{BinaryOp, ExprNode};
  use anydb_plan::ExprTy;
  let mut plan = PlanIr::new();
  let col = plan
    .push_expr(
      ExprNode::Column(0),
      ExprTy {
        sql_type: SqlType::Int8,
        nullable: false,
      },
    )
    .expect("column");
  let lit = plan
    .push_expr(
      ExprNode::Int4(7),
      ExprTy {
        sql_type: SqlType::Int4,
        nullable: false,
      },
    )
    .expect("literal");
  let pred = plan
    .push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: col,
        right: lit,
      },
      ExprTy {
        sql_type: SqlType::Bool,
        nullable: true,
      },
    )
    .expect("expr");
  let scan = plan
    .push_node(PlanNode::Scan(Box::new(ScanNode {
      table_id: TableId::new(1),
      schema_sig: 1,
      col_li: 0..0,
      key_slot: Some(0),
      sys_col_li: Vec::new(),
      filter: Some(pred),
      tier_policy: TierPolicy::HOT_ONLY,
      order_li: Vec::new(),
    })))
    .expect("scan");
  let plan = plan.with_root(scan);
  let plan_ref = plan.as_ref();
  let push = PushdownSplitter::<PgDialect>::new(plan_ref, SplitterCtx::default())
    .split(plan.root())
    .expect("split");
  let scan = ScanExplain::from_pushdown(&push, None);
  let op_li: Vec<&str> = scan.operator_li.iter().map(|op| op.op.as_str()).collect();
  assert_eq!(op_li, ["TableScan", "Selection"]);
  let range = scan.range_li.first().expect("range");
  assert_ne!(range.start_key, "00");
  assert_ne!(range.end_key, "ff");
  assert_ne!(range.start_key, range.end_key);
}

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
  assert!(parsed.as_array().is_some());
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
