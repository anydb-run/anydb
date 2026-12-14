//! Oracle multi-table insert arms bind through the generic planner.

use anydb_base::{ColId, RoleId, SchemaId, ScopeId, SqlType, TableId, TierPolicy};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_expr::{ExprNode, FuncId};
use anydb_plan::{
  AggFunc, BindContext, BoundValue, CatalogSnapshotView, Error as PlanError, IrBinder,
  MergeActionPlan, OFFLINE_DB_ID, OFFLINE_DB_NAME, OFFLINE_TENANT_ID, PlanIr, PlanNode,
  RoleContext, SchemaMeta, Slot, StmtKind, TableSnapshot,
  opt::{LocalExec, SplitterCtx, TiKvExec, TiKvPushdownSplitter},
};
use anydb_sql_dialect::OracleDialect;
use anydb_sql_ir::{
  Assignment, BinaryOp, DeleteStmt, FromItem, FuncCall, HierarchyQuery, Ident, InsertSource,
  InsertStmt, IrExpr, IrStmt, MergeAction, MergeMatch, MergeSource, MergeStmt, MergeWhen,
  NullOrder, ObjectName, OrderByItem, QueryStmt, SelectCore, SelectItem, SetExpr, SortDir,
  TableRef, UnaryOp, UpdateStmt,
};
use hipstr::LocalHipStr;

const SCHEMA_ID: SchemaId = SchemaId::new(2);

fn table(name: &str, table_id: u64, col_li: &[(&str, SqlType)]) -> TableSnapshot {
  let column_li = col_li
    .iter()
    .enumerate()
    .map(|(index, (col_name, ty))| {
      ColumnMeta::new(
        ColId::new(u32::try_from(index + 1).unwrap_or(1)),
        col_name,
        *ty,
      )
    })
    .collect();
  let meta = TableMeta {
    tenant_id: OFFLINE_TENANT_ID,
    db_id: OFFLINE_DB_ID,
    schema_id: SCHEMA_ID,
    table_id: TableId::new(table_id),
    name: LocalHipStr::from(String::from(name)),
    pg_oid: FIRST_USER_OID + u32::try_from(table_id).unwrap_or(1),
    phys_table_id: 1_024 + table_id as i64,
    scope_id: Some(ScopeId::new(7)),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  };
  TableSnapshot::from_meta(meta)
}

fn schema() -> SchemaMeta {
  SchemaMeta {
    schema_id: SCHEMA_ID,
    db_id: OFFLINE_DB_ID,
    name: LocalHipStr::from(String::from("ALICE")),
    owner_role_id: RoleId::new(1),
  }
}

fn col(name: &str) -> IrExpr {
  IrExpr::Column {
    qualifier_li: Vec::new(),
    name: Ident::new(name),
  }
}

fn qcol(qualifier: &str, name: &str) -> IrExpr {
  IrExpr::Column {
    qualifier_li: vec![Ident::new(qualifier)],
    name: Ident::new(name),
  }
}

fn int(value: i128) -> IrExpr {
  IrExpr::Int(value)
}

fn text(value: &str) -> IrExpr {
  IrExpr::Text(LocalHipStr::from(String::from(value)))
}

fn binary(op: BinaryOp, left: IrExpr, right: IrExpr) -> IrExpr {
  IrExpr::Binary {
    op,
    left: Box::new(left),
    right: Box::new(right),
  }
}

fn call(name: &str, arg_li: Vec<IrExpr>) -> IrExpr {
  IrExpr::FuncCall(Box::new(FuncCall {
    name: ObjectName::simple(name),
    arg_li,
    distinct: false,
    filter: None,
    order_by_li: Vec::new(),
    over: None,
  }))
}

fn table_from(name: &str) -> FromItem {
  FromItem::Table {
    name: ObjectName::simple(name),
    alias: None,
  }
}

fn query(
  item_li: Vec<SelectItem>,
  from_li: Vec<FromItem>,
  where_clause: Option<IrExpr>,
) -> QueryStmt {
  QueryStmt {
    with: None,
    body: SetExpr::Select(Box::new(SelectCore {
      distinct: false,
      item_li,
      from_li,
      where_clause: where_clause.map(Box::new),
      group_by_li: Vec::new(),
      having: None,
    })),
    hierarchy: None,
    sibling_order: false,
    order_by_li: Vec::new(),
    limit: None,
    offset: None,
    locking_li: Vec::new(),
  }
}

/// Binds one statement against `table_li`.
fn try_bind_stmt(table_li: &[TableSnapshot], stmt: &IrStmt) -> Result<PlanIr, PlanError> {
  let schema_li = [schema()];
  let view = CatalogSnapshotView::new(&[], &schema_li, table_li, &[], &[]);
  let ctx =
    BindContext::<OracleDialect>::new(OFFLINE_TENANT_ID, OFFLINE_DB_ID, OFFLINE_DB_NAME, "ALICE");
  IrBinder::<_, OracleDialect>::new(&view, ctx, RoleContext::role(RoleId::new(1))).bind(stmt)
}

fn bind_stmt(table_li: &[TableSnapshot], stmt: &IrStmt) -> PlanIr {
  try_bind_stmt(table_li, stmt).expect("bind statement")
}

fn item(expr: IrExpr) -> SelectItem {
  SelectItem { expr, alias: None }
}

/// `SELECT X, Y FROM SRC` used as the multi-table insert source.
fn source_query() -> Box<QueryStmt> {
  Box::new(QueryStmt {
    with: None,
    body: SetExpr::Select(Box::new(SelectCore {
      distinct: false,
      item_li: vec![item(col("X")), item(col("Y"))],
      from_li: vec![FromItem::Table {
        name: ObjectName::simple("SRC"),
        alias: None,
      }],
      where_clause: None,
      group_by_li: Vec::new(),
      having: None,
    })),
    hierarchy: None,
    sibling_order: false,
    order_by_li: Vec::new(),
    limit: None,
    offset: None,
    locking_li: Vec::new(),
  })
}

/// One lowered `INSERT ALL` arm: pick one source column under a guard.
fn arm(table: &str, column: &str, picked: &str, guard: IrExpr) -> IrStmt {
  let outer = QueryStmt {
    with: None,
    body: SetExpr::Select(Box::new(SelectCore {
      distinct: false,
      item_li: vec![item(col(picked))],
      from_li: vec![FromItem::Subquery {
        query: source_query(),
        alias: Some(Ident::new("ORACLE$SRC")),
      }],
      where_clause: Some(Box::new(guard)),
      group_by_li: Vec::new(),
      having: None,
    })),
    hierarchy: None,
    sibling_order: false,
    order_by_li: Vec::new(),
    limit: None,
    offset: None,
    locking_li: Vec::new(),
  };
  IrStmt::Insert(Box::new(InsertStmt {
    with: None,
    table: ObjectName::simple(table),
    alias: None,
    column_li: vec![Ident::new(column)],
    source: InsertSource::Query(Box::new(outer)),
    on_conflict: None,
    returning_li: Vec::new(),
    returning_into_li: Vec::new(),
  }))
}

#[test]
fn lowered_insert_all_arms_bind_independently() {
  let table_li = [
    table("BIG", 1, &[("A", SqlType::Int8)]),
    table("SMALL", 2, &[("B", SqlType::Int8)]),
    table("SRC", 3, &[("X", SqlType::Int8), ("Y", SqlType::Int8)]),
  ];
  let schema_li = [schema()];
  let view = CatalogSnapshotView::new(&[], &schema_li, &table_li, &[], &[]);
  let positive = IrExpr::Binary {
    op: BinaryOp::Gt,
    left: Box::new(col("X")),
    right: Box::new(int(10)),
  };
  let negative = IrExpr::Unary {
    op: UnaryOp::Not,
    expr: Box::new(positive.clone()),
  };
  for stmt in [
    arm("BIG", "A", "X", positive),
    arm("SMALL", "B", "Y", negative),
  ] {
    let ctx =
      BindContext::<OracleDialect>::new(OFFLINE_TENANT_ID, OFFLINE_DB_ID, OFFLINE_DB_NAME, "ALICE");
    let plan = IrBinder::<_, OracleDialect>::new(&view, ctx, RoleContext::role(RoleId::new(1)))
      .bind(&stmt)
      .expect("bind insert arm");
    assert_eq!(plan.stmt_kind(), StmtKind::Insert);
    // The target relation and the shared source subquery are both pinned.
    assert_eq!(plan.source_li().len(), 2);
  }
}

#[test]
fn merge_insert_values_read_the_source_row_only() {
  let table_li = [
    table("TGT", 4, &[("ID", SqlType::Int8), ("VAL", SqlType::Int8)]),
    table("SRC_T", 5, &[("ID", SqlType::Int8), ("VAL", SqlType::Int8)]),
  ];
  let schema_li = [schema()];
  let view = CatalogSnapshotView::new(&[], &schema_li, &table_li, &[], &[]);
  let merge = MergeStmt {
    with: None,
    target: TableRef {
      name: ObjectName::simple("TGT"),
      alias: Some(Ident::new("T")),
    },
    source: MergeSource::Table(TableRef {
      name: ObjectName::simple("SRC_T"),
      alias: Some(Ident::new("S")),
    }),
    on: IrExpr::Binary {
      op: BinaryOp::Eq,
      left: Box::new(qcol("T", "ID")),
      right: Box::new(qcol("S", "ID")),
    },
    when_li: vec![
      MergeWhen {
        match_kind: MergeMatch::Matched,
        condition: None,
        action: MergeAction::Update {
          set_li: vec![Assignment {
            target: Ident::new("VAL"),
            value: qcol("S", "VAL"),
          }],
          delete_where: None,
        },
      },
      MergeWhen {
        match_kind: MergeMatch::NotMatchedByTarget,
        condition: None,
        action: MergeAction::Insert {
          column_li: vec![Ident::new("ID"), Ident::new("VAL")],
          value_li: vec![qcol("S", "ID"), qcol("S", "VAL")],
        },
      },
    ],
    returning_li: Vec::new(),
    returning_into_li: Vec::new(),
  };
  let stmt = IrStmt::Merge(Box::new(merge));
  let ctx =
    BindContext::<OracleDialect>::new(OFFLINE_TENANT_ID, OFFLINE_DB_ID, OFFLINE_DB_NAME, "ALICE");
  let plan = IrBinder::<_, OracleDialect>::new(&view, ctx, RoleContext::role(RoleId::new(1)))
    .bind(&stmt)
    .expect("bind merge");
  assert_eq!(plan.stmt_kind(), StmtKind::Merge);
  let Some(MergeActionPlan::Insert { value_li, .. }) = plan
    .merge_when_li
    .iter()
    .find(|when| matches!(when.action, MergeActionPlan::Insert { .. }))
    .map(|when| &when.action)
  else {
    panic!("missing insert arm");
  };
  let mut slot_li = Vec::new();
  for expr in &plan.expr_ref_li[value_li.start as usize..value_li.end as usize] {
    match plan.expr_node_li.get(expr.index()) {
      Some(ExprNode::Column(slot)) => slot_li.push(*slot),
      other => panic!("unexpected insert value {other:?}"),
    }
  }
  // Insert values share the `target ++ source` layout with `ON` and the
  // `WHEN` conditions, so the source columns start after the two target
  // columns instead of at zero.
  assert_eq!(slot_li, vec![2, 3]);
}

#[test]
fn dual_select_uses_the_single_row_source() {
  let schema_li = [schema()];
  let view = CatalogSnapshotView::new(&[], &schema_li, &[], &[], &[]);
  let stmt = IrStmt::Select(Box::new(QueryStmt {
    with: None,
    body: SetExpr::Select(Box::new(SelectCore {
      distinct: false,
      item_li: vec![item(IrExpr::Int(1))],
      from_li: Vec::new(),
      where_clause: None,
      group_by_li: Vec::new(),
      having: None,
    })),
    hierarchy: None,
    sibling_order: false,
    order_by_li: Vec::new(),
    limit: None,
    offset: None,
    locking_li: Vec::new(),
  }));
  let ctx =
    BindContext::<OracleDialect>::new(OFFLINE_TENANT_ID, OFFLINE_DB_ID, OFFLINE_DB_NAME, "ALICE");
  let plan = IrBinder::<_, OracleDialect>::new(&view, ctx, RoleContext::role(RoleId::new(1)))
    .bind(&stmt)
    .expect("bind DUAL select");
  assert!(plan.output_li().len() == 1);
  assert_eq!(plan.param_li().len(), 0);
}

#[test]
fn merge_update_delete_where_is_one_post_update_side_entry() {
  let table_li = [
    table("TGT", 6, &[("ID", SqlType::Int8), ("VAL", SqlType::Int8)]),
    table("SRC_T", 7, &[("ID", SqlType::Int8), ("VAL", SqlType::Int8)]),
  ];
  let merge = MergeStmt {
    with: None,
    target: TableRef {
      name: ObjectName::simple("TGT"),
      alias: Some(Ident::new("T")),
    },
    source: MergeSource::Table(TableRef {
      name: ObjectName::simple("SRC_T"),
      alias: Some(Ident::new("S")),
    }),
    on: binary(BinaryOp::Eq, qcol("T", "ID"), qcol("S", "ID")),
    when_li: vec![MergeWhen {
      match_kind: MergeMatch::Matched,
      condition: None,
      action: MergeAction::Update {
        set_li: vec![Assignment {
          target: Ident::new("VAL"),
          value: qcol("S", "VAL"),
        }],
        delete_where: Some(Box::new(binary(BinaryOp::Eq, qcol("S", "VAL"), int(5)))),
      },
    }],
    returning_li: Vec::new(),
    returning_into_li: Vec::new(),
  };
  let plan = bind_stmt(&table_li, &IrStmt::Merge(Box::new(merge)));
  assert_eq!(plan.merge_when_li.len(), 1);
  assert!(matches!(
    plan.merge_when_li[0].action,
    MergeActionPlan::Update { .. }
  ));
  let delete_where = plan
    .merge_delete_where_of(plan.root(), 0)
    .expect("post-update delete predicate");
  // The predicate is bound against `target ++ source`, so `S.VAL` sits after
  // the two target columns.
  let Some(ExprNode::Binary { left, .. }) = plan.expr_node_li.get(delete_where.index()) else {
    panic!("expected a comparison");
  };
  assert!(matches!(
    plan.expr_node_li.get(left.index()),
    Some(ExprNode::Column(3))
  ));
}

#[test]
fn hierarchy_and_sequence_carriers_block_tikv_pushdown() {
  let table_li = [table(
    "T",
    8,
    &[("ID", SqlType::Int8), ("MGR", SqlType::Int8)],
  )];
  let mut hierarchy_query = query(
    vec![item(col("ID")), item(col("LEVEL"))],
    vec![table_from("T")],
    None,
  );
  hierarchy_query.hierarchy = Some(Box::new(HierarchyQuery {
    start_with: Some(Box::new(IrExpr::IsNull {
      expr: Box::new(col("MGR")),
      negated: false,
    })),
    connect_by: Box::new(binary(
      BinaryOp::Eq,
      IrExpr::Prior {
        expr: Box::new(col("ID")),
      },
      col("MGR"),
    )),
    nocycle: false,
  }));
  let hierarchy = IrStmt::Select(Box::new(hierarchy_query));
  let sequence = IrStmt::Select(Box::new(query(
    vec![item(call(
      "NEXTVAL",
      vec![IrExpr::Text(LocalHipStr::from(String::from("SEQ")))],
    ))],
    vec![table_from("T")],
    None,
  )));
  for stmt in [hierarchy, sequence] {
    let plan = bind_stmt(&table_li, &stmt);
    let split = TiKvPushdownSplitter::<OracleDialect>::new(plan.as_ref(), SplitterCtx::default())
      .split(plan.root())
      .expect("split");
    assert!(
      !split.has_tikv(),
      "a hierarchy or sequence carrier must keep the plan on the host"
    );
  }
}

#[test]
fn rownum_update_and_delete_record_their_row_limits() {
  let table_li = [table("T", 9, &[("ID", SqlType::Int8)])];
  let update = UpdateStmt {
    with: None,
    table: ObjectName::simple("T"),
    alias: None,
    set_li: vec![Assignment {
      target: Ident::new("ID"),
      value: int(9),
    }],
    from_li: Vec::new(),
    where_clause: Some(Box::new(binary(BinaryOp::LtEq, col("ROWNUM"), int(2)))),
    returning_li: Vec::new(),
    returning_into_li: Vec::new(),
  };
  let plan = bind_stmt(&table_li, &IrStmt::Update(Box::new(update)));
  assert_eq!(plan.dml_rownum_limit_of(plan.root()), Some(2));

  let delete = DeleteStmt {
    with: None,
    table: ObjectName::simple("T"),
    alias: None,
    using_li: Vec::new(),
    where_clause: Some(Box::new(binary(BinaryOp::NotEq, col("ROWNUM"), int(3)))),
    returning_li: Vec::new(),
    returning_into_li: Vec::new(),
  };
  let plan = bind_stmt(&table_li, &IrStmt::Delete(Box::new(delete)));
  // `ROWNUM != 3` stops after two rows.
  assert_eq!(plan.dml_rownum_limit_of(plan.root()), Some(2));
}

#[test]
fn sequence_calls_in_update_set_bind_to_the_dml_sequence_table() {
  let table_li = [table("T", 10, &[("ID", SqlType::Int8)])];
  let update = UpdateStmt {
    with: None,
    table: ObjectName::simple("T"),
    alias: None,
    set_li: vec![Assignment {
      target: Ident::new("ID"),
      value: call(
        "NEXTVAL",
        vec![IrExpr::Text(LocalHipStr::from(String::from("SEQ")))],
      ),
    }],
    from_li: Vec::new(),
    where_clause: None,
    returning_li: Vec::new(),
    returning_into_li: Vec::new(),
  };
  let plan = bind_stmt(&table_li, &IrStmt::Update(Box::new(update)));
  let sequence = plan
    .dml_sequence_of(plan.root())
    .expect("DML sequence entry");
  assert_eq!(sequence.base, 1);
  assert_eq!(sequence.call_li.len(), 1);
}

#[test]
fn order_siblings_without_connect_by_is_rejected() {
  let table_li = [table("T", 11, &[("ID", SqlType::Int8)])];
  let stmt = IrStmt::Select(Box::new(QueryStmt {
    with: None,
    body: SetExpr::Select(Box::new(SelectCore {
      distinct: false,
      item_li: vec![item(col("ID"))],
      from_li: vec![table_from("T")],
      where_clause: None,
      group_by_li: Vec::new(),
      having: None,
    })),
    hierarchy: None,
    sibling_order: true,
    order_by_li: vec![OrderByItem {
      expr: col("ID"),
      direction: SortDir::Default,
      null_order: NullOrder::Default,
    }],
    limit: None,
    offset: None,
    locking_li: Vec::new(),
  }));
  assert!(try_bind_stmt(&table_li, &stmt).is_err());
}

#[test]
fn connect_by_pseudo_functions_reject_arguments() {
  let table_li = [table(
    "T",
    12,
    &[("ID", SqlType::Int8), ("MGR", SqlType::Int8)],
  )];
  let mut query = query(
    vec![item(call("CONNECT_BY_ISLEAF", vec![int(1)]))],
    vec![table_from("T")],
    None,
  );
  query.hierarchy = Some(Box::new(HierarchyQuery {
    start_with: Some(Box::new(IrExpr::IsNull {
      expr: Box::new(col("MGR")),
      negated: false,
    })),
    connect_by: Box::new(binary(
      BinaryOp::Eq,
      IrExpr::Prior {
        expr: Box::new(col("ID")),
      },
      col("MGR"),
    )),
    nocycle: false,
  }));
  let stmt = IrStmt::Select(Box::new(query));
  assert!(try_bind_stmt(&table_li, &stmt).is_err());
}

#[test]
fn merge_insert_value_count_must_match_the_target_columns() {
  let table_li = [
    table("TGT", 13, &[("ID", SqlType::Int8), ("VAL", SqlType::Int8)]),
    table(
      "SRC_T",
      14,
      &[("ID", SqlType::Int8), ("VAL", SqlType::Int8)],
    ),
  ];
  let merge = MergeStmt {
    with: None,
    target: TableRef {
      name: ObjectName::simple("TGT"),
      alias: Some(Ident::new("T")),
    },
    source: MergeSource::Table(TableRef {
      name: ObjectName::simple("SRC_T"),
      alias: Some(Ident::new("S")),
    }),
    on: binary(BinaryOp::Eq, qcol("T", "ID"), qcol("S", "ID")),
    when_li: vec![MergeWhen {
      match_kind: MergeMatch::NotMatchedByTarget,
      condition: None,
      action: MergeAction::Insert {
        column_li: vec![Ident::new("ID"), Ident::new("VAL")],
        value_li: vec![qcol("S", "ID")],
      },
    }],
    returning_li: Vec::new(),
    returning_into_li: Vec::new(),
  };
  assert!(try_bind_stmt(&table_li, &IrStmt::Merge(Box::new(merge))).is_err());
}

#[test]
fn oracle_builtin_names_lower_to_dedicated_ids() {
  let table_li = [table("T", 20, &[("X", SqlType::Int8)])];
  let case_li = [
    (call("NVL", vec![col("X"), int(0)]), FuncId::Nvl),
    (call("NVL2", vec![col("X"), int(1), int(0)]), FuncId::Nvl2),
    (
      call("DECODE", vec![col("X"), int(1), text("a"), text("b")]),
      FuncId::OracleDecode,
    ),
    (
      call("SUBSTR", vec![col("X"), int(1), int(2)]),
      FuncId::OracleSubstr,
    ),
    (call("INSTR", vec![col("X"), text("a")]), FuncId::Instr),
    (
      call("CONTAINS", vec![col("X"), text("a")]),
      FuncId::Contains,
    ),
    (
      call("TO_CHAR", vec![col("X"), text("9999")]),
      FuncId::OracleToChar,
    ),
  ];
  for (expr, expected) in case_li {
    let stmt = IrStmt::Select(Box::new(query(
      vec![item(expr)],
      vec![table_from("T")],
      None,
    )));
    let plan = bind_stmt(&table_li, &stmt);
    assert!(
      plan.expr_node_li.iter().any(|node| matches!(
        node,
        ExprNode::FuncCall { id, .. } if *id == expected
      )),
      "expected {expected:?}"
    );
  }
}

#[test]
fn listagg_lowers_to_one_string_aggregate() {
  let table_li = [table("T", 21, &[("X", SqlType::Text)])];
  let listagg = IrExpr::FuncCall(Box::new(FuncCall {
    name: ObjectName::simple("LISTAGG"),
    arg_li: vec![col("X"), text(",")],
    distinct: true,
    filter: None,
    order_by_li: vec![OrderByItem {
      expr: col("X"),
      direction: SortDir::Asc,
      null_order: NullOrder::Default,
    }],
    over: None,
  }));
  let stmt = IrStmt::Select(Box::new(query(
    vec![item(listagg)],
    vec![table_from("T")],
    None,
  )));
  let plan = bind_stmt(&table_li, &stmt);
  assert!(
    plan
      .node_li
      .iter()
      .any(|node| matches!(node, PlanNode::Aggregate(_)))
  );
  let item = plan
    .agg_item_li
    .iter()
    .find(|item| item.func == AggFunc::StringAgg)
    .expect("LISTAGG aggregate item");
  assert!(item.distinct);
  assert!(item.delim.is_some());
  assert_eq!(item.order_li.end - item.order_li.start, 1);
}

#[test]
fn sys_context_folds_to_the_session_user() {
  let stmt = IrStmt::Select(Box::new(query(
    vec![item(call(
      "SYS_CONTEXT",
      vec![text("USERENV"), text("CURRENT_USER")],
    ))],
    Vec::new(),
    None,
  )));
  let plan = bind_stmt(&[], &stmt);
  assert!(plan.slot_li.iter().any(|slot| matches!(
    slot,
    Slot::Literal(BoundValue::Text(value)) if value.as_str() == "ALICE"
  )));
}

#[test]
fn oracle_only_functions_stay_out_of_tikv_selection() {
  let table_li = [table("T", 22, &[("X", SqlType::Text)])];
  let stmt = IrStmt::Select(Box::new(query(
    vec![item(col("X"))],
    vec![table_from("T")],
    Some(call("CONTAINS", vec![col("X"), text("foo")])),
  )));
  let plan = bind_stmt(&table_li, &stmt);
  let split = TiKvPushdownSplitter::<OracleDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())
    .expect("split");
  assert!(!split.has_exec(|exec| matches!(exec, TiKvExec::Selection { .. })));
  assert!(
    split
      .has_local(|exec| matches!(exec, LocalExec::LocalFilter { pred_li } if !pred_li.is_empty()))
  );
}

#[test]
fn insert_values_sequence_rows_use_one_carrier_per_row() {
  let table_li = [table("TGT", 15, &[("ID", SqlType::Int8)])];
  let nextval = || {
    call(
      "NEXTVAL",
      vec![IrExpr::Text(LocalHipStr::from(String::from("SEQ")))],
    )
  };
  let insert = InsertStmt {
    with: None,
    table: ObjectName::simple("TGT"),
    alias: None,
    column_li: vec![Ident::new("ID")],
    source: InsertSource::RowList(vec![vec![nextval()], vec![nextval()]]),
    on_conflict: None,
    returning_li: Vec::new(),
    returning_into_li: Vec::new(),
  };
  let plan = bind_stmt(&table_li, &IrStmt::Insert(Box::new(insert)));
  assert_eq!(plan.sequence_li.len(), 2);
  assert!(
    plan
      .node_li
      .iter()
      .any(|node| matches!(node, PlanNode::SetOp { .. }))
  );
  let Some(PlanNode::Insert(insert)) = plan.node(plan.root()) else {
    panic!("expected an insert root");
  };
  assert!(insert.source_plan.is_some());
}

#[test]
fn coalesce_lowers_to_the_short_circuit_node() {
  let table_li = [table("T", 22, &[("X", SqlType::Int8)])];
  let stmt = IrStmt::Select(Box::new(query(
    vec![item(call("COALESCE", vec![col("X"), int(1)]))],
    vec![table_from("T")],
    None,
  )));
  let plan = bind_stmt(&table_li, &stmt);
  assert!(
    plan
      .expr_node_li
      .iter()
      .any(|node| matches!(node, ExprNode::Coalesce(_)))
  );
  // The result carries the common argument type, never `AnyElement`.
  assert_eq!(plan.output_li[0].sql_type, SqlType::Int8);
}
