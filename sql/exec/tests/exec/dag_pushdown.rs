//! `PushdownPlan -> DagPlan` compilation and paged TiKV execution.

use anydb_base::{ColId, DatabaseId, IndexId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy, TimeoutBudget};
use anydb_catalog::{ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_USER_OID, IndexMeta, ReplicaIdentity, TableMeta};
use anydb_exec::{CompiledDag, Compiler, DagCompileCtx, DataRow, ExecContext, LeafBuilder, PhysExec, ScanExec, TiKvDagExec, compile_dag_plan};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_kv::{CoprValue, DagPlan, ExecNode, field_tp::TP_NEW_DECIMAL};
use anydb_kv_mock::{CoprRow, MockCluster, MockTiKvClient};
use anydb_kv_proto::tipb;
use anydb_plan::{AggFunc, ExprTy, PlanId, PlanIr, PlanNode, PlanRef, ScanNode, ScanRoute, opt::PushdownPlan, opt::REQ_TYPE_DAG, opt::ReadStrategy, opt::SCOPE_COL_ID, opt::TiKvExec};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::{NullOrder, SortDir};
use core::num::NonZeroU32;
use hio::MockRuntime;
use std::{cell::RefCell, error, rc::Rc};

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
      ColumnMeta::new(ColId::new(2), "name", SqlType::Text),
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
    pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero test OID"),
    kind: ConstraintKind::PrimaryKey,
    conenforced: true,
    conperiod: false,
    convalidated: true,
    col_li: vec![ColId::new(1)],
    expr_raw: None,
  });
  meta
}

/// Builds a plan of one scan with a filter and a projection.
fn plan() -> PlanIr {
  let scan = ScanNode {
    table_id: TableId::new(4),
    schema_sig: 0,
    scope_id: None,
    col_li: 0..2,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  };
  let mut plan = PlanIr::new();
  plan.node_li.push(PlanNode::Scan(Box::new(scan)));
  plan.col_ref_li = vec![ColId::new(1), ColId::new(2)];
  plan.expr_node_li = vec![
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: ExprId(0),
      right: ExprId(3),
    },
    ExprNode::Int8(1),
  ];
  plan.expr_ty_li = vec![
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    },
    ExprTy {
      sql_type: SqlType::Text,
      nullable: true,
    },
    ExprTy {
      sql_type: SqlType::Bool,
      nullable: true,
    },
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    },
  ];
  plan.root = PlanId(0);
  plan
}

/// Builds the splitter result of the same plan plus a pushed `LIMIT`.
fn pushdown() -> PushdownPlan {
  pushdown_with(vec![
    TiKvExec::TableScan {
      desc: false,
      primary_col_id_li: vec![ColId::new(1)],
      scope_id: None,
    },
    TiKvExec::Selection {
      pred_li: vec![ExprId(2)],
    },
    TiKvExec::Projection {
      expr_li: vec![ExprId(1)],
    },
    TiKvExec::Limit {
      limit: 10,
      partition_by_li: Vec::new(),
    },
  ])
}

fn pushdown_with(exec_li: Vec<TiKvExec>) -> PushdownPlan {
  PushdownPlan {
    exec_li,
    local_li: Vec::new(),
    read: ReadStrategy::store_batch(),
    range_li: Vec::new(),
    paging_size: 64,
    scope_id: None,
    has_join: false,
    runtime_filter: None,
    output_offset_li: vec![0],
    out_field_li: vec![SqlType::Text],
    primary_col_id_li: vec![ColId::new(1)],
    req_type: REQ_TYPE_DAG,
    scan_route: ScanRoute::HotTiKv,
    scan_plan_id: Some(PlanId(0)),
    scan_table_id: Some(TableId::new(4)),
  }
}

fn compile(pushdown: &PushdownPlan) -> anydb_exec::Result<CompiledDag> {
  let plan = plan();
  let leaf: Rc<RefCell<NoLeaf>> = Rc::new(RefCell::new(NoLeaf));
  let compiler = Compiler::<PgDialect, NoSysView, NoLeaf, MockTiKvClient>::new(&plan, leaf);
  compiler.compile_dag(pushdown, DagCompileCtx::new(&table_meta()))
}

#[test]
fn free_compiler_lowers_the_same_dag_as_the_method() -> TestResult {
  let pushdown = pushdown();
  let expected = compile(&pushdown)?;
  let actual =
    compile_dag_plan::<PgDialect>(&plan(), &pushdown, DagCompileCtx::new(&table_meta()))?;
  assert_eq!(actual, expected);
  Ok(())
}

#[test]
fn compiler_lowers_every_pushed_operator() -> TestResult {
  let compiled = compile(&pushdown())?;
  let ExecNode::Limit {
    limit,
    partition_by_li,
    child,
  } = &compiled.plan.root
  else {
    return Err("expected a limit root".into());
  };
  assert_eq!(*limit, 10);
  assert!(partition_by_li.is_empty());
  let ExecNode::Projection { expr_li, child } = child.as_ref() else {
    return Err("expected a projection below the limit".into());
  };
  assert_eq!(expr_li.len(), 1);
  let ExecNode::Selection {
    condition_li,
    child,
  } = child.as_ref()
  else {
    return Err("expected a selection below the projection".into());
  };
  assert_eq!(condition_li.len(), 1);
  let ExecNode::TableScan {
    table_id,
    column_li,
    ..
  } = child.as_ref()
  else {
    return Err("expected a table scan leaf".into());
  };
  assert_eq!(*table_id, 1024);
  assert_eq!(column_li.len(), 2);
  assert_eq!(column_li[0].column_id, 1);
  assert!(column_li[0].pk_handle);
  assert_eq!(compiled.paging_size(), 0);
  Ok(())
}

#[test]
fn paging_is_kept_only_without_a_blocking_operator() -> TestResult {
  let paging = pushdown_with(vec![
    TiKvExec::TableScan {
      desc: false,
      primary_col_id_li: vec![ColId::new(1)],
      scope_id: None,
    },
    TiKvExec::Selection {
      pred_li: vec![ExprId(2)],
    },
    TiKvExec::Projection {
      expr_li: vec![ExprId(1)],
    },
  ]);
  assert_eq!(compile(&paging)?.paging_size(), 64);
  Ok(())
}

#[test]
fn compiler_rejects_a_plan_without_a_scan() -> TestResult {
  let mut empty = pushdown();
  empty.exec_li.clear();
  assert!(compile(&empty).is_err());
  let mut two_scans = pushdown();
  two_scans.exec_li.insert(
    1,
    TiKvExec::TableScan {
      desc: false,
      primary_col_id_li: vec![ColId::new(1)],
      scope_id: None,
    },
  );
  assert!(compile(&two_scans).is_err());
  Ok(())
}

#[test]
fn compiled_dag_runs_over_the_mock_coprocessor() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    cluster.seed_table(
      1024,
      vec![
        CoprRow::new(
          Vec::new(),
          vec![CoprValue::Int(1), CoprValue::Text("a".into())],
        ),
        CoprRow::new(
          Vec::new(),
          vec![CoprValue::Int(2), CoprValue::Text("b".into())],
        ),
      ],
    );
    let compiled = compile(&pushdown())?;
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Dag(
      TiKvDagExec::new(
        client,
        compiled.plan.clone(),
        Vec::new(),
        Vec::new(),
        cluster.tso_one(),
        vec![SqlType::Text],
      )
      .with_paging_size(compiled.paging_size()),
    )));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    let mut row_li: Vec<DataRow> = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      row_li.extend(chunk.row_iter());
    }
    assert_eq!(row_li, vec![vec![OwnedDatum::Text("b".into())]]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

fn index_meta() -> TableMeta {
  let mut meta = table_meta();
  meta.index_li = vec![IndexMeta::new(
    IndexId::new(1),
    "idx_name",
    FIRST_USER_OID + 2,
    vec![ColId::new(2)],
  )];
  meta
}

#[test]
fn compiler_lowers_an_index_scan_with_handle_columns() -> TestResult {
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
  plan.col_ref_li = vec![ColId::new(2), ColId::new(1)];
  let mut pushdown = pushdown_with(vec![TiKvExec::IndexScan {
    desc: true,
    index_id: IndexId::new(1),
    primary_col_id_len: 1,
    primary_col_id_li: vec![ColId::new(1)],
    scope_id: None,
  }]);
  pushdown.output_offset_li = vec![0, 1];
  pushdown.out_field_li = vec![SqlType::Text, SqlType::Int8];
  let leaf: Rc<RefCell<NoLeaf>> = Rc::new(RefCell::new(NoLeaf));
  let compiled = Compiler::<PgDialect, NoSysView, NoLeaf, MockTiKvClient>::new(&plan, leaf)
    .compile_dag(&pushdown, DagCompileCtx::new(&index_meta()))?;
  let ExecNode::IndexScan {
    table_id,
    index_id,
    desc,
    column_li,
    primary_col_id_li,
    ..
  } = &compiled.plan.root
  else {
    return Err("expected an index scan root".into());
  };
  assert_eq!(*table_id, 1024);
  assert_eq!(*index_id, 1);
  assert!(*desc);
  assert_eq!(column_li.len(), 2);
  assert!(!column_li[0].pk_handle);
  assert_eq!(column_li[1].column_id, -1);
  assert!(column_li[1].pk_handle);
  assert!(primary_col_id_li.is_empty());
  Ok(())
}

#[test]
fn partial_aggregate_lowers_to_a_streamed_aggregation() -> TestResult {
  let mut plan = plan();
  plan.agg_item_li = vec![anydb_plan::AggItem {
    func: AggFunc::Count,
    arg: None,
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
  pushdown.output_offset_li = vec![0];
  pushdown.out_field_li = vec![SqlType::Int8];
  let leaf: Rc<RefCell<NoLeaf>> = Rc::new(RefCell::new(NoLeaf));
  let compiled = Compiler::<PgDialect, NoSysView, NoLeaf, MockTiKvClient>::new(&plan, leaf)
    .compile_dag(&pushdown, DagCompileCtx::new(&table_meta()))?;
  let ExecNode::Aggregation {
    agg_func_li,
    streamed,
    ..
  } = &compiled.plan.root
  else {
    return Err("expected an aggregation root".into());
  };
  assert_eq!(agg_func_li.len(), 1);
  assert_eq!(
    agg_func_li[0].child_li.len(),
    1,
    "COUNT(*) must carry a non-null constant child for TiKV"
  );
  assert_eq!(agg_func_li[0].child_li[0].tp, tipb::ExprType::Int64 as i32);
  assert!(*streamed);
  assert_eq!(compiled.paging_size(), 0);
  Ok(())
}

#[test]
fn partial_aggregate_compiles_over_a_zero_column_scan() -> TestResult {
  let mut plan = plan();
  let Some(PlanNode::Scan(scan)) = plan.node_li.first_mut() else {
    return Err("expected scan root".into());
  };
  scan.col_li = 0..0;
  plan.col_ref_li.clear();
  plan.agg_item_li = vec![anydb_plan::AggItem {
    func: AggFunc::Count,
    arg: None,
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
  pushdown.output_offset_li = vec![0];
  pushdown.out_field_li = vec![SqlType::Uint8];
  let leaf: Rc<RefCell<NoLeaf>> = Rc::new(RefCell::new(NoLeaf));
  let compiled = Compiler::<PgDialect, NoSysView, NoLeaf, MockTiKvClient>::new(&plan, leaf)
    .compile_dag(&pushdown, DagCompileCtx::new(&table_meta()))?;
  let ExecNode::Aggregation { child, .. } = &compiled.plan.root else {
    return Err("expected an aggregation root".into());
  };
  let ExecNode::TableScan { column_li, .. } = child.as_ref() else {
    return Err("expected a table scan below the aggregation".into());
  };
  assert_eq!(column_li.len(), 1, "TiKV needs one column to count rows");
  assert_eq!(column_li[0].column_id, -1);
  assert!(column_li[0].pk_handle);
  let layout = compiled
    .partial_agg
    .as_ref()
    .ok_or("zero-column partial aggregate must expose its layout")?;
  assert_eq!(layout.out_ty, vec![SqlType::Uint8]);
  Ok(())
}

#[test]
fn partial_aggregate_over_a_bounded_numeric_column_is_rejected() -> TestResult {
  let mut meta = table_meta();
  let mut amount = ColumnMeta::new(ColId::new(2), "amount", SqlType::Numeric);
  // PostgreSQL packs `numeric(10, 2)` as `((precision << 16) | scale) + 4`.
  amount.typmod = ((10_i32 << 16) | 2) + 4;
  amount.has_non_finite_numeric = true;
  meta.column_li[1] = amount;
  let mut plan = plan();
  plan.expr_node_li = vec![ExprNode::Column(0), ExprNode::Column(1)];
  plan.expr_ty_li = vec![
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    },
    ExprTy {
      sql_type: SqlType::Numeric,
      nullable: false,
    },
  ];
  plan.agg_item_li = vec![anydb_plan::AggItem {
    func: AggFunc::Count,
    arg: Some(ExprId(1)),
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
  pushdown.output_offset_li = vec![0];
  let leaf: Rc<RefCell<NoLeaf>> = Rc::new(RefCell::new(NoLeaf));
  let err = Compiler::<PgDialect, NoSysView, NoLeaf, MockTiKvClient>::new(&plan, leaf)
    .compile_dag(&pushdown, DagCompileCtx::new(&meta));
  assert!(err.is_err(), "non-finite numeric must stay off TiKV table scan");
  Ok(())
}

#[test]
fn partial_aggregate_over_a_finite_bounded_numeric_column_compiles() -> TestResult {
  let mut meta = table_meta();
  let mut amount = ColumnMeta::new(ColId::new(2), "amount", SqlType::Numeric);
  amount.typmod = ((15_i32 << 16) | 2) + 4;
  meta.column_li[1] = amount;
  let mut plan = plan();
  plan.expr_node_li = vec![ExprNode::Column(0), ExprNode::Column(1)];
  plan.expr_ty_li = vec![
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    },
    ExprTy {
      sql_type: SqlType::Numeric,
      nullable: false,
    },
  ];
  plan.agg_item_li = vec![anydb_plan::AggItem {
    func: AggFunc::Count,
    arg: Some(ExprId(1)),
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
  pushdown.output_offset_li = vec![0];
  let leaf: Rc<RefCell<NoLeaf>> = Rc::new(RefCell::new(NoLeaf));
  let compiled = Compiler::<PgDialect, NoSysView, NoLeaf, MockTiKvClient>::new(&plan, leaf)
    .compile_dag(&pushdown, DagCompileCtx::new(&meta))?;
  let ExecNode::Aggregation { agg_func_li, .. } = &compiled.plan.root else {
    return Err("expected an aggregation root".into());
  };
  assert_eq!(agg_func_li[0].child_li.len(), 1);
  let cast = &agg_func_li[0].child_li[0];
  assert_eq!(cast.tp, tipb::ExprType::ScalarFunc as i32);
  assert_eq!(cast.sig, tipb::ScalarFuncSig::CastDecimalAsDecimal as i32);
  let field = cast
    .field_type
    .as_ref()
    .ok_or("numeric column expression must carry a field type")?;
  assert_eq!(field.tp, TP_NEW_DECIMAL);
  assert_eq!(field.flen, 15);
  assert_eq!(field.decimal, 2);
  Ok(())
}

#[test]
fn mode_a_zero_column_count_avoids_synthetic_int_handle() -> TestResult {
  let mut meta = table_meta();
  meta.scope_id = Some(anydb_base::ScopeId::new(7));
  let mut plan = plan();
  plan.node_li[0] = PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(4),
    schema_sig: 1,
    scope_id: meta.scope_id,
    col_li: 0..0,
    key_slot: None,
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  }));
  plan.agg_item_li = vec![anydb_plan::AggItem {
    func: AggFunc::Count,
    arg: None,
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
      primary_col_id_li: vec![SCOPE_COL_ID, ColId::new(1)],
      scope_id: meta.scope_id,
    },
    TiKvExec::PartialAgg {
      group_by_li: Vec::new(),
      agg_li: vec![0],
      streamed: true,
    },
  ]);
  pushdown.output_offset_li = vec![0];
  let leaf: Rc<RefCell<NoLeaf>> = Rc::new(RefCell::new(NoLeaf));
  let compiled = Compiler::<PgDialect, NoSysView, NoLeaf, MockTiKvClient>::new(&plan, leaf)
    .compile_dag(&pushdown, DagCompileCtx::new(&meta))?;
  let ExecNode::Aggregation { child, .. } = &compiled.plan.root else {
    return Err("expected aggregation root".into());
  };
  let ExecNode::TableScan { column_li, .. } = child.as_ref() else {
    return Err("expected table scan child".into());
  };
  assert_eq!(column_li.len(), 1);
  assert_eq!(column_li[0].column_id, 1);
  assert!(!column_li[0].pk_handle);
  Ok(())
}

#[test]
fn mode_a_index_scan_places_scope_at_key_col_zero() -> TestResult {
  let mut meta = table_meta();
  meta.scope_id = Some(anydb_base::ScopeId::new(7));
  meta.index_li.push(anydb_catalog::IndexMeta::new(
    IndexId::new(5),
    "idx_name",
    FIRST_USER_OID + 2,
    vec![ColId::new(2)],
  ));
  let mut plan = plan();
  plan.col_ref_li = vec![ColId::new(2), ColId::new(1)];
  plan.node_li[0] = PlanNode::IndexScan(Box::new(anydb_plan::IndexScanNode {
    table_id: TableId::new(4),
    index_id: IndexId::new(5),
    schema_sig: 1,
    scope_id: meta.scope_id,
    col_li: 0..2,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    index_only: true,
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  }));
  let mut pushdown = pushdown_with(vec![TiKvExec::IndexScan {
    desc: false,
    index_id: IndexId::new(5),
    primary_col_id_len: 2,
    primary_col_id_li: vec![SCOPE_COL_ID, ColId::new(1)],
    scope_id: meta.scope_id,
  }]);
  pushdown.output_offset_li = vec![0, 1];
  let leaf: Rc<RefCell<NoLeaf>> = Rc::new(RefCell::new(NoLeaf));
  let compiled = Compiler::<PgDialect, NoSysView, NoLeaf, MockTiKvClient>::new(&plan, leaf)
    .compile_dag(&pushdown, DagCompileCtx::new(&meta))?;
  let ExecNode::Projection { expr_li, child } = &compiled.plan.root else {
    return Err("expected projection stripping scope column".into());
  };
  assert_eq!(expr_li.len(), 2);
  let ExecNode::IndexScan {
    column_li,
    primary_col_id_li,
    ..
  } = child.as_ref()
  else {
    return Err("expected index scan child".into());
  };
  assert_eq!(column_li.len(), 3);
  assert_eq!(column_li[0].column_id, 0);
  assert!(!column_li[0].pk_handle);
  assert_eq!(column_li[1].column_id, 2);
  assert!(!column_li[1].pk_handle);
  assert_eq!(column_li[2].column_id, 1);
  assert!(!column_li[2].pk_handle);
  assert_eq!(primary_col_id_li, &vec![1]);
  Ok(())
}

#[test]
fn top_n_lowers_to_a_global_top_n_and_disables_paging() -> TestResult {
  let mut plan = plan();
  plan.sort_key_li = vec![anydb_plan::SortKey {
    expr: ExprId(0),
    dir: SortDir::Asc,
    null_order: NullOrder::First,
  }];
  let mut pushdown = pushdown_with(vec![
    TiKvExec::TableScan {
      desc: false,
      primary_col_id_li: vec![ColId::new(1)],
      scope_id: None,
    },
    TiKvExec::TopN {
      k: 5,
      order_by_li: plan.sort_key_li.clone(),
      partition_by_li: Vec::new(),
      paging_size: 0,
      vector_metric: None,
    },
  ]);
  pushdown.output_offset_li = vec![0, 1];
  let leaf: Rc<RefCell<NoLeaf>> = Rc::new(RefCell::new(NoLeaf));
  let compiled = Compiler::<PgDialect, NoSysView, NoLeaf, MockTiKvClient>::new(&plan, leaf)
    .compile_dag(&pushdown, DagCompileCtx::new(&table_meta()))?;
  let ExecNode::TopN {
    limit,
    order_by_li,
    partition_by_li,
    ..
  } = &compiled.plan.root
  else {
    return Err("expected a top-n root".into());
  };
  assert_eq!(*limit, 5);
  assert_eq!(order_by_li.len(), 1);
  assert!(partition_by_li.is_empty());
  assert_eq!(compiled.paging_size(), 0);
  Ok(())
}

#[test]
fn executor_paging_tracks_the_compiled_plan_shape() -> TestResult {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb")?;
  let backend = || MockTiKvClient::new(cluster.clone(), codec.clone());
  let plain = TiKvDagExec::new(
    backend(),
    DagPlan::table_scan(1024, Vec::new()),
    Vec::new(),
    Vec::new(),
    cluster.tso_one(),
    vec![SqlType::Int8],
  )
  .with_paging_size(64);
  assert_eq!(plain.paging_size(), 64);

  let aggregated = TiKvDagExec::new(
    backend(),
    DagPlan::table_scan(1024, Vec::new()).with_aggregation(Vec::new(), Vec::new(), true),
    Vec::new(),
    Vec::new(),
    cluster.tso_one(),
    vec![SqlType::Int8],
  )
  .with_paging_size(64);
  assert_eq!(aggregated.paging_size(), 0);

  let top_n = TiKvDagExec::new(
    backend(),
    DagPlan::table_scan(1024, Vec::new()).with_top_n(Vec::new(), 5, Vec::new()),
    Vec::new(),
    Vec::new(),
    cluster.tso_one(),
    vec![SqlType::Int8],
  )
  .with_paging_size(64);
  assert_eq!(top_n.paging_size(), 0);
  Ok(())
}

#[path = "dag_pushdown/layout.rs"]
mod layout;
