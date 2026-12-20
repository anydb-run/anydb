//! Tests for `r20p4`: descending `TableScan` DAG compilation, mixed-direction
//! `StreamAgg` execution (`O(1)` memory), and redundant outer `Sort` elimination.

use core::num::NonZeroU32;
use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta,
};
use anydb_exec::{
  Compiler, DagCompileCtx, ExecContext, ExecutorMeta, LeafBuilder, PhysExec, compile,
  compile_dag_plan,
};
use anydb_expr::ExprNode;
use anydb_kv::ExecNode;
use anydb_kv_mock::MockTiKvClient;
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, ExprTy, OutputCol, PlanId, PlanIr, PlanNode, PlanRef, ScanNode,
  ScanRoute,
  ir::SortKey,
  opt::{PushdownPlan, REQ_TYPE_DAG, ReadStrategy, TiKvExec, order::elide_redundant_sort},
};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{NullOrder, SortDir};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

struct NoLeaf;

impl LeafBuilder<MockTiKvClient> for NoLeaf {
  fn build_leaf(
    &mut self,
    _plan: &PlanRef<'_>,
    _id: PlanId,
  ) -> anydb_exec::Result<Option<Box<PhysExec<MockTiKvClient>>>> {
    Ok(None)
  }
}

struct NoDefaultLeaf;

impl LeafBuilder for NoDefaultLeaf {
  fn build_leaf(
    &mut self,
    _plan: &PlanRef<'_>,
    _id: PlanId,
  ) -> anydb_exec::Result<Option<Box<PhysExec>>> {
    Ok(None)
  }
}

fn table_meta() -> TableMeta {
  let mut meta = TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 1024,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "v", SqlType::Int8),
    ],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  };
  meta.constraint_li.push(ConstraintMeta {
    name: "t_pkey".into(),
    pg_oid: NonZeroU32::MIN,
    kind: ConstraintKind::PrimaryKey,
    col_li: vec![ColId::new(1)],
    conenforced: true,
    convalidated: true,
    conperiod: false,
    expr_raw: None,
  });
  meta
}

#[test]
fn compile_dag_lowers_descending_table_scan_regular_and_handle_only() -> TestResult {
  let meta = table_meta();

  // Regular TableScan(desc=true) sets ExecNode::TableScan.desc = true.
  let mut plan = PlanIr::new();
  plan.col_ref_li = vec![ColId::new(1), ColId::new(2)];
  let scan_id = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(4),
    schema_sig: 0,
    scope_id: None,
    col_li: 0..2,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  let pushdown = PushdownPlan {
    exec_li: vec![TiKvExec::TableScan {
      desc: true,
      primary_col_id_li: vec![ColId::new(1)],
      scope_id: None,
    }],
    local_li: Vec::new(),
    read: ReadStrategy::store_batch(),
    range_li: Vec::new(),
    paging_size: 64,
    scope_id: None,
    has_join: false,
    runtime_filter: None,
    output_offset_li: vec![0, 1],
    out_field_li: vec![SqlType::Int8, SqlType::Int8],
    primary_col_id_li: vec![ColId::new(1)],
    req_type: REQ_TYPE_DAG,
    scan_route: ScanRoute::HotTiKv,
    scan_plan_id: Some(scan_id),
    scan_table_id: Some(TableId::new(4)),
  };
  let leaf = Rc::new(RefCell::new(NoLeaf));
  let compiled = Compiler::<PgDialect, NoSysView, NoLeaf, MockTiKvClient>::new(&plan, leaf)
    .compile_dag(&pushdown, DagCompileCtx::new(&meta))?;
  let ExecNode::TableScan { desc, table_id, column_li, .. } = &compiled.plan.root else {
    return Err("expected TableScan root".into());
  };
  assert!(*desc);
  assert_eq!(*table_id, 1024);
  assert_eq!(column_li.len(), 2);
  assert_eq!(compiled.paging_size(), 64);

  // Zero-column synthetic handle fast path also propagates desc=true.
  let mut empty_plan = PlanIr::new();
  let empty_scan = empty_plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(4),
    schema_sig: 0,
    scope_id: None,
    col_li: 0..0,
    key_slot: None,
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  let mut empty_pd = pushdown;
  empty_pd.scan_plan_id = Some(empty_scan);
  empty_pd.output_offset_li = Vec::new();
  empty_pd.out_field_li = Vec::new();
  let compiled_empty = compile_dag_plan::<PgDialect>(&empty_plan, &empty_pd, DagCompileCtx::new(&meta))?;
  let ExecNode::TableScan { desc, column_li, .. } = &compiled_empty.plan.root else {
    return Err("expected synthetic handle TableScan root".into());
  };
  assert!(*desc);
  assert_eq!(column_li.len(), 1);
  assert!(column_li[0].pk_handle);
  Ok(())
}

#[test]
fn compile_uses_stream_agg_over_mixed_dir_sort_and_elides_outer_sort() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut plan = PlanIr::new();
    let i8_ty = ExprTy { sql_type: SqlType::Int8, nullable: false };
    let rows = [(1i64, 10i64), (1, 20), (1, 10), (2, 5), (2, 5)];
    let r_start = u32::try_from(plan.expr_ref_li.len())?;
    for &(a, b) in &rows {
      let ea = plan.push_expr(ExprNode::Int8(a), i8_ty)?;
      let eb = plan.push_expr(ExprNode::Int8(b), i8_ty)?;
      plan.push_expr_ref(ea)?;
      plan.push_expr_ref(eb)?;
    }
    let r_end = u32::try_from(plan.expr_ref_li.len())?;
    let values = plan.push_node(PlanNode::Values(anydb_plan::ValuesNode {
      item_li: r_start..r_end,
      col_len: 2,
    }))?;
    let c0 = plan.push_expr(ExprNode::Column(0), i8_ty)?;
    let c1 = plan.push_expr(ExprNode::Column(1), i8_ty)?;
    let s_in = plan.mark_sort_key();
    plan.push_sort_key(SortKey { expr: c0, dir: SortDir::Asc, null_order: NullOrder::First })?;
    plan.push_sort_key(SortKey { expr: c1, dir: SortDir::Desc, null_order: NullOrder::Last })?;
    let inner_keys = plan.sort_range_tail(s_in)?;
    let inner_sort = plan.push_node(PlanNode::Sort { input: values, key_li: inner_keys })?;

    // Outer redundant Sort(c0 ASC) above Sort(c0 ASC, c1 DESC) is eliminated at compile time.
    let s_out = plan.mark_sort_key();
    plan.push_sort_key(SortKey { expr: c0, dir: SortDir::Asc, null_order: NullOrder::First })?;
    let outer_keys = plan.sort_range_tail(s_out)?;
    let outer_sort = plan.push_node(PlanNode::Sort { input: inner_sort, key_li: outer_keys })?;
    let mut sort_plan = plan.clone();
    sort_plan.root = outer_sort;
    sort_plan.output_li = vec![
      OutputCol { name_id: 0, sql_type: SqlType::Int8, type_mod: -1, elem_type: None, enum_type_oid: None, nullable: false, hidden: false },
      OutputCol { name_id: 1, sql_type: SqlType::Int8, type_mod: -1, elem_type: None, enum_type_oid: None, nullable: false, hidden: false },
    ];
    let mut exec = compile::<PgDialect, NoSysView, _>(&sort_plan, Rc::new(RefCell::new(NoDefaultLeaf)))?;
    assert!(matches!(exec, PhysExec::Sort(_)));
    let mut ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty());
    let mut sorted_got = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      sorted_got.extend(chunk.row_iter());
    }
    assert_eq!(
      sorted_got,
      vec![
        vec![OwnedDatum::Int8(1), OwnedDatum::Int8(20)],
        vec![OwnedDatum::Int8(1), OwnedDatum::Int8(10)],
        vec![OwnedDatum::Int8(1), OwnedDatum::Int8(10)],
        vec![OwnedDatum::Int8(2), OwnedDatum::Int8(5)],
        vec![OwnedDatum::Int8(2), OwnedDatum::Int8(5)],
      ]
    );
    // Plan-level check verifies outer Sort is elided cleanly while inner Sort remains.
    let mut elided = sort_plan;
    elide_redundant_sort(&mut elided, |_| NullOrder::Last);
    assert_eq!(elided.root, inner_sort);

    // Aggregate(GROUP BY c0, c1, COUNT(*)) above Sort(c0 ASC, c1 DESC) uses streaming O(1) mode.
    let g_start = u32::try_from(plan.expr_ref_li.len())?;
    plan.push_expr_ref(c0)?;
    plan.push_expr_ref(c1)?;
    let g_end = u32::try_from(plan.expr_ref_li.len())?;
    let item_idx = u32::try_from(plan.agg_item_li.len())?;
    plan.agg_item_li.push(AggItem {
      func: AggFunc::Count,
      arg: None,
      delim: None,
      distinct: false,
      filter: None,
      order_li: 0..0,
      within_group_dir: None,
    });
    let a_start = u32::try_from(plan.agg_ref_li.len())?;
    plan.agg_ref_li.push(item_idx);
    let a_end = u32::try_from(plan.agg_ref_li.len())?;
    let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
      input: inner_sort,
      group_li: g_start..g_end,
      agg_li: a_start..a_end,
      having: None,
      grouping_set_li: Vec::new(),
    })))?;
    plan.root = agg;
    let mut agg_exec = compile::<PgDialect, NoSysView, _>(&plan, Rc::new(RefCell::new(NoDefaultLeaf)))?;
    assert!(matches!(agg_exec, PhysExec::Aggregate(_)));
    assert_eq!(agg_exec.name(), "StreamAgg");
    let mut ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty());
    let mut got = Vec::new();
    while let Some(chunk) = agg_exec.next_chunk(&mut ctx).await? {
      got.extend(chunk.row_iter());
    }
    assert_eq!(
      got,
      vec![
        vec![OwnedDatum::Int8(1), OwnedDatum::Int8(20), OwnedDatum::Int8(1)],
        vec![OwnedDatum::Int8(1), OwnedDatum::Int8(10), OwnedDatum::Int8(2)],
        vec![OwnedDatum::Int8(2), OwnedDatum::Int8(5), OwnedDatum::Int8(2)],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
