use anydb_base::{ColId, IndexId, OwnedDatum, SqlType, TableId, TierPolicy, TimeoutBudget};
use anydb_catalog::{FIRST_USER_OID, IndexMeta};
use anydb_exec::{Compiler, DagCompileCtx, ExecContext, PartialStateCol, PhysExec, ScanExec, TiKvDagExec};
use anydb_expr::ExprId;
use anydb_kv::{CoprValue, DagPlan, ExecNode};
use anydb_kv_mock::{CoprRow, MockCluster, MockTiKvClient};
use anydb_plan::{AggFunc, AggItem, PlanNode, opt::DagRuntimeStat, opt::TiKvExec};
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::MockRuntime;
use std::{cell::RefCell, error, rc::Rc};

use super::{TestResult, NoLeaf, table_meta, plan, pushdown_with, index_meta};

#[test]
fn common_handle_index_scan_requests_every_handle_column() -> TestResult {
  let mut table = table_meta();
  table.constraint_li[0].col_li = vec![ColId::new(2)];
  table.index_li = vec![IndexMeta::new(
    IndexId::new(1),
    "idx_id",
    FIRST_USER_OID + 3,
    vec![ColId::new(1)],
  )];
  let mut plan = plan();
  plan.node_li = vec![PlanNode::IndexScan(Box::new(anydb_plan::IndexScanNode {
    table_id: TableId::new(4),
    index_id: IndexId::new(1),
    schema_sig: 0,
    scope_id: None,
    col_li: 0..2,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    index_only: true,
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  }))];
  plan.col_ref_li = vec![ColId::new(1), ColId::new(2)];
  let mut pushdown = pushdown_with(vec![TiKvExec::IndexScan {
    desc: false,
    index_id: IndexId::new(1),
    primary_col_id_len: 1,
    primary_col_id_li: vec![ColId::new(2)],
    scope_id: None,
  }]);
  pushdown.output_offset_li = vec![0, 1];
  let leaf: Rc<RefCell<NoLeaf>> = Rc::new(RefCell::new(NoLeaf));
  let compiled = Compiler::<PgDialect, NoSysView, NoLeaf, MockTiKvClient>::new(&plan, leaf)
    .compile_dag(&pushdown, DagCompileCtx::new(&table))?;
  let ExecNode::IndexScan {
    column_li,
    primary_col_id_li,
    ..
  } = &compiled.plan.root
  else {
    return Err("expected an index scan root".into());
  };
  assert_eq!(column_li.len(), 2);
  assert_eq!(column_li[0].column_id, 1);
  assert!(!column_li[0].pk_handle);
  assert_eq!(column_li[1].column_id, 2);
  assert!(!column_li[1].pk_handle);
  assert_eq!(primary_col_id_li, &vec![2]);
  Ok(())
}

#[test]
fn index_lookup_lowers_to_an_index_scan_leaf() -> TestResult {
  let mut plan = plan();
  plan.node_li = vec![PlanNode::IndexScan(Box::new(anydb_plan::IndexScanNode {
    table_id: TableId::new(4),
    index_id: IndexId::new(1),
    schema_sig: 0,
    scope_id: None,
    col_li: 0..2,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    index_only: false,
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  }))];
  plan.col_ref_li = vec![ColId::new(2), ColId::new(1)];
  let mut pushdown = pushdown_with(vec![TiKvExec::IndexLookUp {
    index_id: IndexId::new(1),
    primary_col_id_len: 1,
    primary_col_id_li: vec![ColId::new(1)],
    scope_id: None,
  }]);
  pushdown.output_offset_li = vec![0, 1];
  let leaf: Rc<RefCell<NoLeaf>> = Rc::new(RefCell::new(NoLeaf));
  let compiled = Compiler::<PgDialect, NoSysView, NoLeaf, MockTiKvClient>::new(&plan, leaf)
    .compile_dag(&pushdown, DagCompileCtx::new(&index_meta()))?;
  let ExecNode::IndexScan {
    desc, column_li, ..
  } = &compiled.plan.root
  else {
    return Err("expected an index scan root".into());
  };
  assert!(!*desc);
  assert_eq!(column_li.len(), 2);
  Ok(())
}

#[test]
fn partial_average_compiles_with_the_wire_expanded_width() -> TestResult {
  let mut plan = plan();
  plan.agg_item_li = vec![anydb_plan::AggItem {
    func: AggFunc::Avg,
    arg: Some(ExprId(0)),
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  }];
  plan.agg_ref_li = vec![0];
  let mut pushdown = pushdown_with(vec![
    TiKvExec::TableScan {
      desc: false,
      primary_col_id_li: vec![ColId::new(1)],
      scope_id: None,
    },
    TiKvExec::PartialAgg {
      group_by_li: Vec::new(),
      agg_li: vec![0],
      streamed: true,
    },
  ]);
  // The splitter records one logical `avg` output while TiKV carries the
  // `(count, sum)` pair on the wire.
  pushdown.output_offset_li = vec![0];
  pushdown.out_field_li = vec![SqlType::Float8];
  let leaf: Rc<RefCell<NoLeaf>> = Rc::new(RefCell::new(NoLeaf));
  let compiled = Compiler::<PgDialect, NoSysView, NoLeaf, MockTiKvClient>::new(&plan, leaf)
    .compile_dag(&pushdown, DagCompileCtx::new(&table_meta()))?;
  let ExecNode::Aggregation { agg_func_li, .. } = &compiled.plan.root else {
    return Err("expected an aggregation root".into());
  };
  assert_eq!(agg_func_li.len(), 1);
  assert_eq!(compiled.plan.out_col_cnt(), 2);
  assert_eq!(compiled.paging_size(), 0);
  let layout = compiled
    .partial_agg
    .as_ref()
    .ok_or("partial aggregate must expose its merge layout")?;
  assert_eq!(layout.out_ty, vec![SqlType::Uint8, SqlType::Numeric]);
  assert_eq!(layout.agg_state_li.len(), 1);
  assert_eq!(layout.agg_state_li[0].count, 0);
  assert_eq!(layout.agg_state_li[0].sum, 1);
  assert!(layout.group_col_li.is_empty());
  Ok(())
}

#[test]
fn partial_aggregate_layout_tracks_states_groups_and_field_types() -> TestResult {
  let mut plan = plan();
  plan.agg_item_li = vec![
    AggItem {
      func: AggFunc::Count,
      arg: None,
      delim: None,
      distinct: false,
      filter: None,
      order_li: 0..0,
      within_group_dir: None,
    },
    AggItem {
      func: AggFunc::Sum,
      arg: Some(ExprId(0)),
      delim: None,
      distinct: false,
      filter: None,
      order_li: 0..0,
      within_group_dir: None,
    },
    AggItem {
      func: AggFunc::Avg,
      arg: Some(ExprId(0)),
      delim: None,
      distinct: false,
      filter: None,
      order_li: 0..0,
      within_group_dir: None,
    },
    AggItem {
      func: AggFunc::Min,
      arg: Some(ExprId(1)),
      delim: None,
      distinct: false,
      filter: None,
      order_li: 0..0,
      within_group_dir: None,
    },
    AggItem {
      func: AggFunc::Max,
      arg: Some(ExprId(0)),
      delim: None,
      distinct: false,
      filter: None,
      order_li: 0..0,
      within_group_dir: None,
    },
  ];
  plan.agg_ref_li = vec![0, 1, 2, 3, 4];
  let mut pushdown = pushdown_with(vec![
    TiKvExec::TableScan {
      desc: false,
      primary_col_id_li: vec![ColId::new(1)],
      scope_id: None,
    },
    TiKvExec::PartialAgg {
      group_by_li: vec![ExprId(1)],
      agg_li: vec![0, 1, 2, 3, 4],
      streamed: false,
    },
  ]);
  // The logical width counts `avg` once while its wire layout expands to two
  // state columns before the trailing group column.
  pushdown.output_offset_li = vec![0; 6];
  let leaf: Rc<RefCell<NoLeaf>> = Rc::new(RefCell::new(NoLeaf));
  let compiled = Compiler::<PgDialect, NoSysView, NoLeaf, MockTiKvClient>::new(&plan, leaf)
    .compile_dag(&pushdown, DagCompileCtx::new(&table_meta()))?;
  let layout = compiled
    .partial_agg
    .as_ref()
    .ok_or("partial aggregate must expose its merge layout")?;
  assert_eq!(
    layout.out_ty,
    vec![
      SqlType::Uint8,
      SqlType::Numeric,
      SqlType::Uint8,
      SqlType::Numeric,
      SqlType::Text,
      SqlType::Int8,
      SqlType::Text,
    ]
  );
  assert_eq!(
    layout.agg_state_li,
    vec![
      PartialStateCol {
        count: 0,
        sum: 0,
        variance: None,
      },
      PartialStateCol {
        count: 0,
        sum: 1,
        variance: None,
      },
      PartialStateCol {
        count: 2,
        sum: 3,
        variance: None,
      },
      PartialStateCol {
        count: 0,
        sum: 4,
        variance: None,
      },
      PartialStateCol {
        count: 0,
        sum: 5,
        variance: None,
      },
    ]
  );
  assert_eq!(layout.group_col_li, vec![6]);
  assert_eq!(compiled.plan.out_col_cnt(), 7);
  let expected_field_li = [
    SqlType::Uint8,
    SqlType::Numeric,
    SqlType::Uint8,
    SqlType::Numeric,
    SqlType::Text,
    SqlType::Int8,
    SqlType::Text,
  ]
  .map(anydb_kv::field_type);
  assert_eq!(compiled.plan.out_field_li(), expected_field_li);
  assert_eq!(compiled.paging_size(), 0);
  Ok(())
}

#[test]
fn non_covering_lookup_compiles_against_its_logical_projection() -> TestResult {
  let mut plan = plan();
  plan.node_li = vec![PlanNode::IndexScan(Box::new(anydb_plan::IndexScanNode {
    table_id: TableId::new(4),
    index_id: IndexId::new(1),
    schema_sig: 0,
    scope_id: None,
    col_li: 0..3,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    index_only: false,
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  }))];
  plan.col_ref_li = vec![ColId::new(2), ColId::new(3), ColId::new(1)];
  let mut pushdown = pushdown_with(vec![TiKvExec::IndexLookUp {
    index_id: IndexId::new(1),
    primary_col_id_len: 1,
    primary_col_id_li: vec![ColId::new(1)],
    scope_id: None,
  }]);
  // The index side emits only `(key, handle)` wire columns, while the lookup
  // stage names three table columns before projection.
  pushdown.output_offset_li = vec![0, 1, 2];
  pushdown.out_field_li = Vec::new();
  let leaf: Rc<RefCell<NoLeaf>> = Rc::new(RefCell::new(NoLeaf));
  let compiled = Compiler::<PgDialect, NoSysView, NoLeaf, MockTiKvClient>::new(&plan, leaf)
    .compile_dag(&pushdown, DagCompileCtx::new(&index_meta()))?;
  let ExecNode::IndexScan { column_li, .. } = &compiled.plan.root else {
    return Err("expected an index scan root".into());
  };
  assert_eq!(column_li.len(), 2);
  Ok(())
}

#[test]
fn dag_cop_cache_flag_reaches_the_backend_and_counts_hits() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    cluster.seed_table(
      1024,
      vec![CoprRow::new(
        Vec::new(),
        vec![CoprValue::Int(1), CoprValue::Text("a".into())],
      )],
    );
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let dag = TiKvDagExec::new(
      client,
      DagPlan::table_scan(1024, Vec::new()),
      Vec::new(),
      Vec::new(),
      cluster.tso_one(),
      vec![SqlType::Int8, SqlType::Text],
    )
    .with_paging_size(64)
    .with_cop_cache(true);
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Dag(dag)));
    let stat = Rc::new(RefCell::new(DagRuntimeStat::default()));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty())
        .with_dag_stat(Rc::clone(&stat));
    let mut rows = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      for row in 0..chunk.row_len() {
        rows.push(chunk.owned(row, 0).unwrap_or(OwnedDatum::Null));
      }
    }
    assert_eq!(rows, vec![OwnedDatum::Int8(1)]);
    let stat = stat.borrow();
    assert_eq!(stat.cache_hit, 1, "the cache flag must reach the backend");
    assert_eq!(stat.cache_miss, 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn dag_execution_fills_the_runtime_counters() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    cluster.seed_table(
      1024,
      vec![CoprRow::new(
        Vec::new(),
        vec![CoprValue::Int(1), CoprValue::Text("a".into())],
      )],
    );
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let dag = TiKvDagExec::new(
      client,
      DagPlan::table_scan(1024, Vec::new()),
      Vec::new(),
      Vec::new(),
      cluster.tso_one(),
      vec![SqlType::Int8, SqlType::Text],
    )
    .with_paging_size(64);
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Dag(dag)));
    let stat = Rc::new(RefCell::new(DagRuntimeStat::default()));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty())
        .with_dag_stat(Rc::clone(&stat));
    while exec.next_chunk(&mut ctx).await?.is_some() {}
    let stat = stat.borrow();
    assert_eq!(stat.request_cnt, 1);
    assert!(stat.region_cnt >= 1);
    assert!(stat.cache_hit + stat.cache_miss >= 1);
    assert_eq!(stat.leader_read, 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
