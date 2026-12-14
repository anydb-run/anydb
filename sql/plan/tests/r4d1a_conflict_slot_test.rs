//! r4d1a: conflict slots under an online `ADD COLUMN` and arbiter targets.
//!
//! The executor evaluates conflict actions against `existing || proposed`,
//! both laid out with the table's `full_projection`. The binder must encode
//! every slot with that physical layout, so a column in `WriteOnly` /
//! `WriteReorg` state holds its position without shifting the base. The
//! name-resolution set stays narrower than the layout: only the public
//! active columns plus the hidden primary key are addressable, so a
//! `VALUES(col)` over a not-yet-public column reports an unknown column
//! (r4d1ar) instead of silently reading the maintained placeholder.

use core::num::NonZeroU32;

use anydb_base::{ColId, RoleId, SchemaId, ScopeId, SqlType, TableId, TierPolicy};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_USER_OID, ReplicaIdentity, SchemaState,
  TableMeta,
};
use anydb_expr::{ExprId, ExprNode};
use anydb_plan::{
  BindContext, CatalogSnapshotView, ConflictAction, Error, IrBinder, OFFLINE_DB_ID,
  OFFLINE_TENANT_ID, OnConflictPlan, PlanIr, PlanNode, RoleContext, SchemaMeta, TableSnapshot,
};
use anydb_sql_dialect::MariaDbDialect;
use anydb_sql_ir::{
  Assignment, BinaryOp, ConflictAction as IrConflictAction, ConflictClause, ConflictTarget,
  FuncCall, Ident, InsertSource, InsertStmt, IrExpr, IrStmt, ObjectName,
};
use hipstr::LocalHipStr;

/// Declaration order: `pre`(WriteOnly), `id`(Public), `k`(Public), `tail`(WriteReorg).
///
/// Physical slots are therefore `0..4` while the public columns occupy the
/// dense slots `0..2`, which separates the two encodings in every assertion.
fn conflict_table(constraint_li: Vec<ConstraintMeta>) -> TableSnapshot {
  snapshot(base_column_li(), constraint_li)
}

/// Base column set of [`conflict_table`], shared with the `_rowid` variant.
fn base_column_li() -> Vec<ColumnMeta> {
  let mut column_li = vec![
    ColumnMeta::new(ColId::new(1), "pre", SqlType::Int8),
    ColumnMeta::new(ColId::new(2), "id", SqlType::Int8),
    ColumnMeta::new(ColId::new(3), "k", SqlType::Int8),
    ColumnMeta::new(ColId::new(4), "tail", SqlType::Int8),
  ];
  column_li[0].state = SchemaState::WriteOnly;
  column_li[1].not_null = true;
  column_li[3].state = SchemaState::WriteReorg;
  column_li
}

/// Same table plus the implicit `_rowid` of a table without a user primary
/// key: an `Absent` column backed by the internal primary-key constraint.
///
/// Physical slots grow to `0..5`, so the proposed row starts at width 5 and
/// `_rowid` keeps the trailing slot 4 on both rows.
fn rowid_conflict_table(constraint_li: Vec<ConstraintMeta>) -> TableSnapshot {
  let mut column_li = base_column_li();
  let mut rowid = ColumnMeta::new(ColId::new(5), "_rowid", SqlType::Int8);
  rowid.state = SchemaState::Absent;
  rowid.not_null = true;
  column_li.push(rowid);
  snapshot(column_li, constraint_li)
}

/// Internal primary-key constraint backing the implicit `_rowid` column.
fn rowid_pk() -> ConstraintMeta {
  ConstraintMeta {
    name: LocalHipStr::from("pri_rowid"),
    pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero oid"),
    kind: ConstraintKind::PrimaryKey,
    conenforced: true,
    conperiod: false,
    col_li: vec![ColId::new(5)],
    expr_raw: None,
  }
}

/// Wraps one column/constraint pair into a single-table catalog snapshot.
fn snapshot(column_li: Vec<ColumnMeta>, constraint_li: Vec<ConstraintMeta>) -> TableSnapshot {
  let meta = TableMeta {
    tenant_id: OFFLINE_TENANT_ID,
    db_id: OFFLINE_DB_ID,
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: LocalHipStr::from("t"),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 1_024,
    scope_id: Some(ScopeId::new(7)),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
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

fn unique_k() -> ConstraintMeta {
  ConstraintMeta {
    name: LocalHipStr::from("uq_k"),
    pg_oid: NonZeroU32::new(FIRST_USER_OID).expect("non-zero oid"),
    kind: ConstraintKind::Unique,
    conenforced: true,
    conperiod: false,
    col_li: vec![ColId::new(3)],
    expr_raw: None,
  }
}

fn check_id() -> ConstraintMeta {
  ConstraintMeta {
    name: LocalHipStr::from("ck_id"),
    pg_oid: NonZeroU32::new(FIRST_USER_OID).expect("non-zero oid"),
    kind: ConstraintKind::Check,
    conenforced: true,
    conperiod: false,
    col_li: vec![ColId::new(2)],
    expr_raw: None,
  }
}

fn upsert(
  constraint_li: Vec<ConstraintMeta>,
  target: ConflictTarget,
  set_li: Vec<Assignment>,
  action_where: Option<Box<IrExpr>>,
) -> Result<PlanIr, Error> {
  bind_upsert(conflict_table(constraint_li), target, set_li, action_where)
}

/// Binds one upsert over a caller-supplied table snapshot.
fn bind_upsert(
  table: TableSnapshot,
  target: ConflictTarget,
  set_li: Vec<Assignment>,
  action_where: Option<Box<IrExpr>>,
) -> Result<PlanIr, Error> {
  let schema_li = [SchemaMeta {
    schema_id: SchemaId::new(1),
    db_id: OFFLINE_DB_ID,
    name: LocalHipStr::from("public"),
    owner_role_id: RoleId::new(1),
  }];
  let table_li = [table];
  let catalog = CatalogSnapshotView::new(&[], &schema_li, &table_li, &[], &[]);
  let ctx = BindContext::<MariaDbDialect>::new(OFFLINE_TENANT_ID, OFFLINE_DB_ID, "public", "alice");
  let insert = InsertStmt {
    with: None,
    table: ObjectName::simple("t"),
    alias: None,
    column_li: vec![Ident::new("id"), Ident::new("k")],
    source: InsertSource::RowList(vec![vec![int(1), int(2)]]),
    on_conflict: Some(ConflictClause {
      target,
      action: IrConflictAction::DoUpdate {
        set_li,
        where_clause: action_where,
      },
    }),
    returning_li: Vec::new(),
    returning_into_li: Vec::new(),
  };
  IrBinder::<_, MariaDbDialect>::new(&catalog, ctx, RoleContext::role(RoleId::new(1)))
    .bind(&IrStmt::Insert(Box::new(insert)))
}

fn col(name: &str) -> IrExpr {
  IrExpr::Column {
    qualifier_li: Vec::new(),
    name: Ident::new(name),
  }
}

fn int(value: i128) -> IrExpr {
  IrExpr::Int(value)
}

fn values_call(name: &str) -> IrExpr {
  IrExpr::FuncCall(Box::new(FuncCall {
    name: ObjectName::simple("VALUES"),
    arg_li: vec![col(name)],
    distinct: false,
    filter: None,
    order_by_li: Vec::new(),
    over: None,
  }))
}

fn set(target: &str, value: IrExpr) -> Assignment {
  Assignment {
    target: Ident::new(target),
    value,
  }
}

fn conflict_of(plan: &PlanIr) -> &OnConflictPlan {
  match plan.node_li.iter().find_map(|node| match node {
    PlanNode::Insert(insert) => Some(insert),
    _ => None,
  }) {
    Some(insert) => insert.on_conflict.as_ref().expect("conflict clause"),
    None => panic!("missing insert node"),
  }
}

/// Column slot of the first `Column` leaf under one expression.
fn first_col_slot(plan: &PlanIr, id: ExprId) -> u32 {
  match plan.expr_ir().node(id).expect("expression") {
    ExprNode::Column(slot) => *slot,
    ExprNode::Binary { left, .. } => first_col_slot(plan, *left),
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      first_col_slot(plan, *arg)
    }
    other => panic!("expected a column under the expression, got {other:?}"),
  }
}

fn first_assignment_value(plan: &PlanIr) -> ExprId {
  let plan_ref = plan.as_ref();
  let assignment = plan_ref.assignment_li.first().expect("conflict assignment");
  assignment.value
}

#[test]
fn values_slot_targets_the_full_projection_row() {
  // `VALUES(k)` reads the proposed row: physical slot 2 plus the full row
  // width 4. A dense public-only layout would have produced slot 3.
  let plan = upsert(
    Vec::new(),
    ConflictTarget::Any,
    vec![set("k", values_call("k"))],
    None,
  )
  .expect("bind upsert");
  let conflict = conflict_of(&plan);
  assert_eq!(first_col_slot(&plan, first_assignment_value(&plan)), 6);
  let plan_ref = plan.as_ref();
  assert_eq!(
    plan_ref.assignment_li.first().expect("assignment").col_id,
    ColId::new(3)
  );
  assert!(matches!(conflict.action, ConflictAction::Update { .. }));
}

#[test]
fn existing_refs_keep_their_physical_slot() {
  // `id` sits behind the WriteOnly column, so its conflict slot is 1 rather
  // than the dense public slot 0.
  let plan = upsert(
    Vec::new(),
    ConflictTarget::Any,
    vec![set("k", col("id"))],
    None,
  )
  .expect("bind upsert");
  assert_eq!(first_col_slot(&plan, first_assignment_value(&plan)), 1);
}

#[test]
fn values_rejects_a_not_yet_public_proposed_column() {
  // The proposed row keeps maintaining the WriteOnly and WriteReorg slots
  // for the executor's `full_projection` layout, but the proposed name set
  // stays narrowed to the public columns plus the hidden primary key, so
  // `VALUES(pre)` and `VALUES(tail)` report an unknown column (r4d1ar)
  // instead of silently reading the maintained placeholder.
  for name in ["pre", "tail"] {
    let err = upsert(
      Vec::new(),
      ConflictTarget::Any,
      vec![set("k", values_call(name))],
      None,
    )
    .expect_err("not-yet-public proposed column");
    assert!(matches!(err, Error::UndefinedColumn { .. }), "name: {name}");
  }
}

#[test]
fn rejected_values_error_text_keeps_the_user_spelling() {
  // r4d1ar2: the rejection keeps its error type and SQLSTATE, but the
  // message and the diagnostic column must carry the user's spelling instead
  // of the internal `\u{0}values.` synthetic name (no NUL byte anywhere).
  for name in ["pre", "tail"] {
    let err = upsert(
      Vec::new(),
      ConflictTarget::Any,
      vec![set("k", values_call(name))],
      None,
    )
    .expect_err("not-yet-public proposed column");
    assert!(matches!(err, Error::UndefinedColumn { .. }), "name: {name}");
    assert_eq!(err.sqlstate(), "42703");
    let text = err.to_string();
    assert!(!text.contains('\u{0}'), "text: {text}");
    assert!(!text.contains("values."), "text: {text}");
    assert!(text.contains(name), "text: {text}");
    let diag = err.to_diag();
    let message = diag.message.as_str();
    assert!(!message.contains('\u{0}'), "message: {message}");
    assert!(message.contains(name), "message: {message}");
    let column = diag.column.as_ref().expect("diagnostic column").as_str();
    assert_eq!(column, name);
  }
}

#[test]
fn values_still_reaches_public_and_hidden_rowid() {
  // Contrast regression: the public `k` and the implicit `_rowid` primary
  // key stay readable by name on the proposed row, at their full-projection
  // slots over the width-5 layout, while plain `_rowid` keeps addressing
  // the existing row.
  let plan = bind_upsert(
    rowid_conflict_table(vec![rowid_pk()]),
    ConflictTarget::Any,
    vec![set("k", values_call("k"))],
    None,
  )
  .expect("bind upsert");
  assert_eq!(first_col_slot(&plan, first_assignment_value(&plan)), 7);
  let plan = bind_upsert(
    rowid_conflict_table(vec![rowid_pk()]),
    ConflictTarget::Any,
    vec![set("k", values_call("_rowid"))],
    None,
  )
  .expect("bind upsert");
  assert_eq!(first_col_slot(&plan, first_assignment_value(&plan)), 9);
  let plan = bind_upsert(
    rowid_conflict_table(vec![rowid_pk()]),
    ConflictTarget::Any,
    vec![set("k", col("_rowid"))],
    None,
  )
  .expect("bind upsert");
  assert_eq!(first_col_slot(&plan, first_assignment_value(&plan)), 4);
}

#[test]
fn action_where_reads_the_existing_row() {
  let plan = upsert(
    Vec::new(),
    ConflictTarget::Any,
    vec![set("k", values_call("k"))],
    Some(Box::new(IrExpr::Binary {
      op: BinaryOp::Gt,
      left: Box::new(col("id")),
      right: Box::new(int(1)),
    })),
  )
  .expect("bind upsert");
  let conflict = conflict_of(&plan);
  let ConflictAction::Update { where_clause, .. } = &conflict.action else {
    panic!("expected an update action");
  };
  let expr = where_clause.expect("action predicate");
  assert_eq!(first_col_slot(&plan, expr), 1);
}

#[test]
fn arbiter_predicate_binds_over_the_combined_row() {
  let plan = upsert(
    Vec::new(),
    ConflictTarget::ColumnList {
      column_li: vec![Ident::new("k")],
      where_clause: Some(Box::new(IrExpr::Binary {
        op: BinaryOp::Gt,
        left: Box::new(col("k")),
        right: Box::new(int(0)),
      })),
    },
    vec![set("k", values_call("k"))],
    None,
  )
  .expect("bind upsert");
  let conflict = conflict_of(&plan);
  let plan_ref = plan.as_ref();
  assert_eq!(
    plan_ref.col_ref_li[conflict.target_li.start as usize..conflict.target_li.end as usize],
    [ColId::new(3)]
  );
  let expr = conflict.where_clause.expect("arbiter predicate");
  // Plain `k` resolves against the existing row at its physical slot 2.
  assert_eq!(first_col_slot(&plan, expr), 2);
}

#[test]
fn constraint_target_resolves_arbiter_columns() {
  let plan = upsert(
    vec![unique_k()],
    ConflictTarget::Constraint(Ident::new("uq_k")),
    vec![set("k", values_call("k"))],
    None,
  )
  .expect("bind upsert");
  let conflict = conflict_of(&plan);
  let plan_ref = plan.as_ref();
  assert_eq!(
    plan_ref.col_ref_li[conflict.target_li.start as usize..conflict.target_li.end as usize],
    [ColId::new(3)]
  );
  assert!(conflict.where_clause.is_none());
}

#[test]
fn unknown_constraint_target_is_rejected() {
  let err = upsert(
    vec![unique_k()],
    ConflictTarget::Constraint(Ident::new("missing_k")),
    vec![set("k", values_call("k"))],
    None,
  )
  .expect_err("unknown constraint");
  assert!(matches!(err, Error::ConstraintNotFound(_)));
}

#[test]
fn non_unique_constraint_target_is_rejected() {
  let err = upsert(
    vec![check_id()],
    ConflictTarget::Constraint(Ident::new("ck_id")),
    vec![set("k", values_call("k"))],
    None,
  )
  .expect_err("check constraint");
  assert!(matches!(err, Error::Unsupported(_)));
}
