//! Fail-closed regressions for `PlanIr` builders/accessors and `IrBinder`.

use core::num::NonZeroU32;
use std::slice;

use anydb_base::{ColId, IndexId, RoleId, SchemaId, TableId, TierPolicy};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID,
  ReplicaIdentity, TableMeta,
};
use anydb_expr::{ExprId, ExprNode, FuncId};
use anydb_index::VectorMetric;
use anydb_plan::{
  BindContext, BoundValue, CatalogSnapshotView, DmlSequencePlan, Error, ExprTy, HierarchyPlan,
  IndexMergePlan, IrBinder, OFFLINE_DB_ID, OFFLINE_DB_NAME, OFFLINE_ORG_ID, PlanIr, PlanNode,
  RoleContext, SchemaMeta, SequenceCall, SequenceCallKind, SequencePlan, TableSnapshot,
  ir::{HnswAnnPlan, TableSampleMethod, TableSamplePlan},
  shared::try_primary_key_slot,
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{MariaDbDialect, OracleDialect, PgDialect, SqlDialect};
use anydb_sql_ir::{
  BinaryOp, FromItem, FuncCall, Ident, IrExpr, IrStmt, ObjectName, ParamRef, QueryStmt, SelectCore,
  SelectItem, SetExpr, TypeName,
};
use hipstr::LocalHipStr;

fn schema_meta(schema_id: SchemaId, name: &str) -> SchemaMeta {
  SchemaMeta {
    schema_id,
    db_id: OFFLINE_DB_ID,
    name: LocalHipStr::from(String::from(name)),
    owner_role_id: RoleId::new(1),
  }
}

fn make_table(
  schema_id: SchemaId,
  table_id: u64,
  name: &str,
  col_li: &[(&str, SqlType)],
  constraint_li: Vec<ConstraintMeta>,
) -> TableSnapshot {
  let column_li = col_li
    .iter()
    .enumerate()
    .map(|(index, (col_name, ty))| {
      ColumnMeta::new(
        ColId::new(u32::try_from(index + 1).expect("col id")),
        col_name,
        *ty,
      )
    })
    .collect();
  let meta = TableMeta {
    org_id: OFFLINE_ORG_ID,
    db_id: OFFLINE_DB_ID,
    schema_id,
    table_id: TableId::new(table_id),
    name: LocalHipStr::from(String::from(name)),
    pg_oid: FIRST_USER_OID + u32::try_from(table_id).expect("table oid"),
    phys_table_id: FIRST_USER_PHYS_TABLE_ID + i64::try_from(table_id).expect("phys id"),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
    constraint_li,
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  };
  TableSnapshot::from_meta(meta)
}

fn col(name: &str) -> IrExpr {
  IrExpr::Column {
    qualifier_li: Vec::new(),
    name: Ident::new(name),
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

fn binary(op: BinaryOp, left: IrExpr, right: IrExpr) -> IrExpr {
  IrExpr::Binary {
    op,
    left: Box::new(left),
    right: Box::new(right),
  }
}

fn item(expr: IrExpr) -> SelectItem {
  SelectItem { expr, alias: None }
}

fn select_stmt(
  item_li: Vec<SelectItem>,
  from_table: Option<&str>,
  where_clause: Option<IrExpr>,
) -> IrStmt {
  let from_li = from_table
    .map(|name| {
      vec![FromItem::Table {
        name: ObjectName::simple(name),
        alias: None,
      }]
    })
    .unwrap_or_default();
  IrStmt::Select(Box::new(QueryStmt {
    body: SetExpr::Select(Box::new(SelectCore {
      item_li,
      from_li,
      where_clause: where_clause.map(Box::new),
      ..SelectCore::default()
    })),
    ..QueryStmt::default()
  }))
}

fn bind_with<D: SqlDialect>(
  schema_li: &[SchemaMeta],
  table_li: &[TableSnapshot],
  db_name: &str,
  stmt: &IrStmt,
) -> Result<PlanIr, Error> {
  let view = CatalogSnapshotView::new(&[], schema_li, table_li, &[], &[]);
  let ctx = BindContext::<D>::new(OFFLINE_ORG_ID, OFFLINE_DB_ID, db_name, "alice");
  IrBinder::<_, D>::new(&view, ctx, RoleContext::role(RoleId::new(1))).bind(stmt)
}

#[test]
fn checked_side_table_builders_round_trip() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let leaf = plan.push_node(PlanNode::SingleRow)?;
  let carrier = plan.push_node(PlanNode::Lateral {
    input: leaf,
    depth: 0,
  })?;
  let setop = plan.push_node(PlanNode::SingleRow)?;
  let cte_ref = plan.push_node(PlanNode::CteRef(setop))?;

  plan.try_mark_recursive_cte(setop, cte_ref)?;
  plan.try_push_hierarchy(
    carrier,
    HierarchyPlan {
      input: leaf,
      base_width: 0,
      start_with: None,
      connect_by: ExprId(0),
      nocycle: false,
      path_li: Vec::new(),
      sibling_key_li: Vec::new(),
      max_depth: 8,
      uses_prior: false,
    },
  )?;
  let seq_call = SequenceCall {
    kind: SequenceCallKind::NextVal,
    name: String::from("seq"),
  };
  plan.try_push_sequence(
    carrier,
    SequencePlan {
      input: leaf,
      call_li: vec![seq_call.clone()],
      meta_li: Vec::new(),
    },
  )?;
  plan.try_push_index_merge(
    leaf,
    IndexMergePlan {
      table_id: TableId::new(1),
      branch_li: Vec::new(),
      estimated_row_cnt: 1.0,
      estimated_cost: 1.0,
    },
  )?;
  plan.try_push_hnsw_ann(
    leaf,
    HnswAnnPlan {
      index_id: IndexId::new(1),
      vector_col: ColId::new(1),
      vector_slot: 0,
      query_expr: ExprId(0),
      metric: VectorMetric::L2,
      limit: 10,
      offset: 0,
    },
  )?;
  plan.try_push_sample(
    leaf,
    TableSamplePlan {
      method: TableSampleMethod::Bernoulli,
      rate: None,
      repeatable: None,
    },
  )?;
  plan.try_push_dml_sequence(
    carrier,
    DmlSequencePlan {
      base: 1,
      call_li: vec![seq_call],
    },
  )?;
  plan.try_push_merge_delete_where(carrier, 0, ExprId(1))?;
  plan.try_push_dml_rownum_limit(carrier, 5)?;

  assert_eq!(plan.recursive_cte_ref(setop), Some(cte_ref));
  assert!(plan.hierarchy_of(carrier).is_some());
  assert!(plan.sequence_of(carrier).is_some());
  assert!(plan.index_merge_of(leaf).is_some());
  assert!(plan.hnsw_ann_of(leaf).is_some());
  assert!(plan.sample_of(leaf).is_some());
  assert!(plan.dml_sequence_of(carrier).is_some());
  assert_eq!(plan.merge_delete_where_of(carrier, 0), Some(ExprId(1)));
  assert_eq!(plan.dml_rownum_limit_of(carrier), Some(5));
  Ok(())
}

#[test]
fn checked_ir_accessors_reject_out_of_bounds_and_bound_date_renders() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let expr = plan.push_expr(
    ExprNode::Int4(1),
    ExprTy {
      sql_type: SqlType::Int4,
      nullable: false,
    },
  )?;
  let name_id = plan.push_name("col_a")?;

  assert_eq!(plan.try_expr_ty(expr)?.sql_type, SqlType::Int4);
  assert_eq!(plan.try_name(name_id)?, "col_a");
  assert!(matches!(
    plan.try_expr_ty(ExprId(99)),
    Err(Error::InvalidPlan(_))
  ));
  assert!(matches!(plan.try_name(99), Err(Error::InvalidPlan(_))));

  let view = plan.as_ref();
  assert!(matches!(
    view.try_expr_ty(ExprId(99)),
    Err(Error::InvalidPlan(_))
  ));
  assert!(matches!(view.try_name(99), Err(Error::InvalidPlan(_))));
  assert_eq!(view.expr_ty(ExprId(99)), ExprTy::UNKNOWN);
  assert_eq!(view.name(99), "");

  assert_eq!(BoundValue::Date(0).text(), "1970-01-01");
  assert_eq!(BoundValue::Date(i32::MAX).text(), "infinity");
  assert_eq!(BoundValue::Date(i32::MIN).text(), "-infinity");
  assert!(!BoundValue::Date(i32::MAX - 1).text().is_empty());
  Ok(())
}

#[test]
fn corrupt_primary_key_propagates_error_instead_of_silently_hiding() {
  let schema_id = SchemaId::new(1);
  let schema_li = [schema_meta(schema_id, "public")];
  let bad_pk = ConstraintMeta {
    name: LocalHipStr::from("bad_pk"),
    pg_oid: NonZeroU32::new(100).expect("non-zero oid"),
    kind: ConstraintKind::PrimaryKey,
    conenforced: true,
    convalidated: true,
    conperiod: false,
    col_li: Vec::new(),
    expr_raw: None,
  };
  let table = make_table(
    schema_id,
    1,
    "broken",
    &[("id", SqlType::Int8)],
    vec![bad_pk],
  );
  assert!(matches!(
    try_primary_key_slot(&table),
    Err(Error::Catalog(_))
  ));

  let stmt = select_stmt(vec![item(col("id"))], Some("broken"), None);
  let err = bind_with::<MariaDbDialect>(&schema_li, &[table], "public", &stmt)
    .expect_err("corrupt primary key must fail closed");
  assert!(matches!(err, Error::Catalog(_)));
}

#[test]
fn finish_func_call_rejects_bad_arity_including_empty_add_months_and_trunc() -> Result<(), Error> {
  let schema_li = [schema_meta(SchemaId::new(2), "ALICE")];
  for bad_call in [
    call("ADD_MONTHS", Vec::new()),
    call(
      "ADD_MONTHS",
      vec![IrExpr::Text(LocalHipStr::from("2024-01-01"))],
    ),
    call(
      "ADD_MONTHS",
      vec![
        IrExpr::Text(LocalHipStr::from("2024-01-01")),
        IrExpr::Int(1),
        IrExpr::Int(2),
      ],
    ),
    call("TRUNC", Vec::new()),
    call(
      "TRUNC",
      vec![IrExpr::Int(1), IrExpr::Int(2), IrExpr::Int(3)],
    ),
    call("LOWER", Vec::new()),
    call(
      "LOWER",
      vec![
        IrExpr::Text(LocalHipStr::from("a")),
        IrExpr::Text(LocalHipStr::from("b")),
      ],
    ),
    call("DECODE", vec![IrExpr::Int(1), IrExpr::Int(1)]),
    call(
      "REGEXP_REPLACE",
      vec![IrExpr::Text(LocalHipStr::from("a1"))],
    ),
  ] {
    let stmt = select_stmt(vec![item(bad_call)], None, None);
    let err = bind_with::<OracleDialect>(&schema_li, &[], "anydb", &stmt)
      .expect_err("bad function arity must be rejected");
    assert!(matches!(err, Error::UndefinedFunction(_)), "{err:?}");
  }

  let ok_stmt = select_stmt(
    vec![
      item(call(
        "ADD_MONTHS",
        vec![
          IrExpr::Cast {
            expr: Box::new(IrExpr::Text(LocalHipStr::from("2024-01-31"))),
            to: Box::new(TypeName::named(SqlType::Date, "DATE")),
            implicit: false,
          },
          IrExpr::Int(1),
        ],
      )),
      item(call("TRUNC", vec![IrExpr::Float(1.5)])),
      item(call("LOWER", vec![IrExpr::Text(LocalHipStr::from("HI"))])),
      item(call(
        "REGEXP_REPLACE",
        vec![
          IrExpr::Text(LocalHipStr::from("a1b2")),
          IrExpr::Text(LocalHipStr::from("[0-9]")),
        ],
      )),
    ],
    None,
    None,
  );
  let plan = bind_with::<OracleDialect>(&schema_li, &[], "anydb", &ok_stmt)?;
  let out_types: Vec<SqlType> = plan.output_li().iter().map(|c| c.sql_type).collect();
  assert_eq!(
    out_types,
    vec![SqlType::Date, SqlType::Float8, SqlType::Text, SqlType::Text]
  );
  assert!(plan.expr_node_li.iter().any(|n| matches!(
    n,
    ExprNode::FuncCall {
      id: FuncId::AddMonths,
      ..
    }
  )));
  assert!(plan.expr_node_li.iter().any(|n| matches!(
    n,
    ExprNode::FuncCall {
      id: FuncId::OracleRegexpReplace,
      ..
    }
  )));
  Ok(())
}

#[test]
fn binary_coercion_rejects_incompatible_types_and_keeps_valid_temporal_ops() -> Result<(), Error> {
  let schema_id = SchemaId::new(1);
  let schema_li = [schema_meta(schema_id, "public")];
  let table = make_table(
    schema_id,
    1,
    "types",
    &[
      ("d", SqlType::Date),
      ("ts", SqlType::Timestamp),
      ("iv", SqlType::Interval),
      ("j", SqlType::Jsonb),
      ("i", SqlType::Int4),
      ("t", SqlType::Text),
      ("bp", SqlType::Bpchar),
    ],
    Vec::new(),
  );

  for bad_expr in [
    binary(BinaryOp::Add, col("d"), col("j")),
    binary(BinaryOp::Eq, col("d"), col("j")),
    binary(BinaryOp::Add, col("d"), col("d")),
    binary(BinaryOp::Eq, col("i"), col("d")),
    binary(BinaryOp::Add, col("t"), col("t")),
    binary(BinaryOp::Mul, col("iv"), col("j")),
  ] {
    let stmt = select_stmt(vec![item(bad_expr)], Some("types"), None);
    let err = bind_with::<PgDialect>(&schema_li, slice::from_ref(&table), OFFLINE_DB_NAME, &stmt)
      .expect_err("incompatible binary operands must fail");
    assert!(matches!(err, Error::TypeMismatch(_)), "{err:?}");
  }

  let ok_stmt = select_stmt(
    vec![
      item(binary(BinaryOp::Sub, col("d"), col("d"))),
      item(binary(BinaryOp::Add, col("d"), col("i"))),
      item(binary(BinaryOp::Add, col("d"), col("iv"))),
      item(binary(BinaryOp::Sub, col("ts"), col("ts"))),
      item(binary(BinaryOp::Mul, col("iv"), col("i"))),
      item(binary(BinaryOp::Eq, col("d"), col("ts"))),
      item(binary(BinaryOp::Concat, col("t"), col("i"))),
      item(binary(BinaryOp::Eq, col("bp"), col("t"))),
    ],
    Some("types"),
    None,
  );
  let plan = bind_with::<PgDialect>(&schema_li, &[table], OFFLINE_DB_NAME, &ok_stmt)?;
  let out_types: Vec<SqlType> = plan.output_li().iter().map(|c| c.sql_type).collect();
  assert_eq!(
    out_types,
    vec![
      SqlType::Int4,
      SqlType::Date,
      SqlType::Timestamp,
      SqlType::Interval,
      SqlType::Interval,
      SqlType::Bool,
      SqlType::Text,
      SqlType::Bool,
    ]
  );
  Ok(())
}

#[test]
fn param_inference_infers_context_and_preserves_undetermined_unknown() -> Result<(), Error> {
  let schema_id = SchemaId::new(1);
  let schema_li = [schema_meta(schema_id, "public")];
  let table = make_table(
    schema_id,
    1,
    "items",
    &[("id", SqlType::Int8), ("name", SqlType::Text)],
    Vec::new(),
  );
  let p1 = IrExpr::Param(ParamRef::Positional(NonZeroU32::new(1).expect("p1")));
  let p2 = IrExpr::Param(ParamRef::Positional(NonZeroU32::new(2).expect("p2")));

  // `SELECT $1`: query output defaults to `Text`, parameter stays `Unknown`.
  let bare = select_stmt(vec![item(p1.clone())], None, None);
  let plan = bind_with::<PgDialect>(&schema_li, &[], OFFLINE_DB_NAME, &bare)?;
  assert_eq!(plan.output_li()[0].sql_type, SqlType::Text);
  assert_eq!(plan.param_li()[0].sql_type, SqlType::Unknown);

  // `SELECT $1 + 1`: `$1` is inferred as `Int4`.
  let add_one = select_stmt(
    vec![item(binary(BinaryOp::Add, p1.clone(), IrExpr::Int(1)))],
    None,
    None,
  );
  let plan = bind_with::<PgDialect>(&schema_li, &[], OFFLINE_DB_NAME, &add_one)?;
  assert_eq!(plan.output_li()[0].sql_type, SqlType::Int4);
  assert_eq!(plan.param_li()[0].sql_type, SqlType::Int4);

  // `SELECT $1 + $2`: both remain `Unknown`.
  let add_two = select_stmt(
    vec![item(binary(BinaryOp::Add, p1.clone(), p2))],
    None,
    None,
  );
  let plan = bind_with::<PgDialect>(&schema_li, &[], OFFLINE_DB_NAME, &add_two)?;
  assert_eq!(plan.param_li()[0].sql_type, SqlType::Unknown);
  assert_eq!(plan.param_li()[1].sql_type, SqlType::Unknown);

  // `SELECT lower($1) FROM items WHERE id = $1` -> wait, $1 constrained to Int8 or Text.
  let where_id = select_stmt(
    vec![item(col("name"))],
    Some("items"),
    Some(binary(BinaryOp::Eq, col("id"), p1.clone())),
  );
  let plan = bind_with::<PgDialect>(&schema_li, &[table], OFFLINE_DB_NAME, &where_id)?;
  assert_eq!(plan.param_li()[0].sql_type, SqlType::Int8);

  let lower_p1 = select_stmt(vec![item(call("lower", vec![p1]))], None, None);
  let plan = bind_with::<PgDialect>(&schema_li, &[], OFFLINE_DB_NAME, &lower_p1)?;
  assert_eq!(plan.param_li()[0].sql_type, SqlType::Text);
  Ok(())
}
