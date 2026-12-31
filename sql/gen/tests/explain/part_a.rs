use anydb_base::{LockStrength, PrivFlag, TableId, TierPolicy};
use anydb_gen::{
  ExplainOption, NamedExplain, NodeStat, RelationName, RuntimeExplain, ScanExplain, explain,
};
use anydb_plan::{ConflictAction, JoinNode, PlanId, PlanIr, PlanNode, ScanNode, opt::PlanCost};
use anydb_sql_ir::JoinKind;
use sonic_rs::{JsonContainerTrait, JsonValueTrait};

use super::{explain_option, sample_plan};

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
  let planning_ms = entry
    .get("Planning Time")
    .and_then(|v| v.as_f64())
    .expect("Planning Time number");
  assert!(planning_ms >= 0.0);
  let execution_ms = entry
    .get("Execution Time")
    .and_then(|v| v.as_f64())
    .expect("Execution Time number");
  assert!(execution_ms >= 0.0);
  let planning = entry.get("Planning").expect("Planning object");
  assert!(planning.is_object());
  assert_eq!(
    planning.get("Memory Used").and_then(|v| v.as_u64()),
    Some(0)
  );
  let serialization = entry.get("Serialization").expect("Serialization object");
  assert!(serialization.is_object());
  assert_eq!(
    serialization.get("Format").and_then(|v| v.as_str()),
    Some("text")
  );
  assert!(text.contains("Shared Hit Blocks"));
  assert!(text.contains("Actual Total Time"));
  assert!(text.contains("Memory Used"));
}

#[test]
fn json_output_escapes_backspace_and_formfeed() {
  let plan = sample_plan();
  let name_src = NamedExplain::default().with_relation(
    TableId::new(1),
    RelationName::new("schema\x08", "table\x0c"),
  );
  let text = explain(
    &plan.as_ref(),
    &explain_option(&[("format", "json")]),
    &name_src,
    &(),
    None,
  )
  .expect("explain json");
  assert!(text.contains(r#""Schema": "schema\b""#), "{text}");
  assert!(text.contains(r#""Relation Name": "table\f""#), "{text}");
  let value: sonic_rs::Value = sonic_rs::from_str(&text).expect("valid escaped json");
  assert!(value.is_array());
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
fn scan_stats_are_attached_and_rendered() {
  let plan = sample_plan();
  let plan_ref = plan.as_ref();
  let scan = ScanExplain {
    request_cnt: 2,
    key_scanned: 64,
    byte_read: 4096,
    cache_hit: 8,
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
  let scan_json = plan_json.get("ScanStats").expect("scan stats");
  assert_eq!(
    scan_json.get("RequestCount").and_then(|v| v.as_u64()),
    Some(2)
  );
  assert_eq!(
    scan_json.get("KeyScanned").and_then(|v| v.as_u64()),
    Some(64)
  );
  assert_eq!(
    scan_json.get("BytesRead").and_then(|v| v.as_u64()),
    Some(4096)
  );
  assert_eq!(scan_json.get("CacheHit").and_then(|v| v.as_u64()), Some(8));

  let plain_text = explain(
    &plan_ref,
    &explain_option(&[("analyze", "true"), ("scan", "true"), ("format", "text")]),
    &(),
    &(),
    Some(&scan),
  )
  .expect("text scan explain");
  assert!(plain_text.contains("ScanStats request_cnt=2 key_scanned=64 byte_read=4096 cache_hit=8"));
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
