//! Oracle sequence session state and empty-string normalization.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{
  ColId, OwnedDatum, RoleId, SchemaId, ScopeId, SqlType, TableId, TierPolicy, TimeoutBudget,
};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_exec::{
  Compiler, DataRow, ExecContext, LeafBuilder, NoSysViewProvider, PhysExec, SequenceState,
  ValuesExec,
};
use anydb_expr::ExprNode;
use anydb_plan::{
  BindContext, BoundValue, CatalogSnapshotView, ExprTy, IrBinder, OFFLINE_DB_ID, OFFLINE_DB_NAME,
  OFFLINE_TENANT_ID, PlanId, PlanIr, PlanNode, ProjectItem, RoleContext, SchemaMeta, Slot,
  TableSnapshot,
};
use anydb_sql_dialect::OracleDialect;
use anydb_sql_ir::{
  FromItem, FuncCall, Ident, IrExpr, IrStmt, ObjectName, QueryStmt, SelectCore, SelectItem, SetExpr,
};
use hio::MockRuntime;
use hipstr::LocalHipStr;

type TestResult = Result<(), Box<dyn error::Error>>;

const SCHEMA_ID: SchemaId = SchemaId::new(2);

struct NoLeaf;

impl LeafBuilder for NoLeaf {
  fn build_leaf(
    &mut self,
    _plan: &anydb_plan::PlanRef<'_>,
    _id: PlanId,
  ) -> anydb_exec::Result<Option<Box<PhysExec>>> {
    Ok(None)
  }
}

struct RowLeaf(Vec<SqlType>, Vec<DataRow>);

impl LeafBuilder for RowLeaf {
  fn build_leaf(
    &mut self,
    _plan: &anydb_plan::PlanRef<'_>,
    _id: PlanId,
  ) -> anydb_exec::Result<Option<Box<PhysExec>>> {
    Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
      self.0.clone(),
      self.1.clone(),
    )))))
  }
}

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
  TableSnapshot::from_meta(TableMeta {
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
  })
}

fn schema() -> SchemaMeta {
  SchemaMeta {
    schema_id: SCHEMA_ID,
    db_id: OFFLINE_DB_ID,
    name: LocalHipStr::from(String::from("ALICE")),
    owner_role_id: RoleId::new(1),
  }
}

fn bind(table_li: &[TableSnapshot], stmt: &IrStmt) -> PlanIr {
  let schema_li = [schema()];
  let view = CatalogSnapshotView::new(&[], &schema_li, table_li, &[], &[]);
  let ctx =
    BindContext::<OracleDialect>::new(OFFLINE_TENANT_ID, OFFLINE_DB_ID, OFFLINE_DB_NAME, "ALICE");
  IrBinder::<_, OracleDialect>::new(&view, ctx, RoleContext::role(RoleId::new(1)))
    .bind(stmt)
    .expect("bind statement")
}

fn select(item_li: Vec<SelectItem>, from_li: Vec<FromItem>) -> IrStmt {
  IrStmt::Select(Box::new(QueryStmt {
    with: None,
    body: SetExpr::Select(Box::new(SelectCore {
      distinct: false,
      item_li,
      from_li,
      where_clause: None,
      group_by_li: Vec::new(),
      having: None,
    })),
    order_by_li: Vec::new(),
    limit: None,
    offset: None,
    locking_li: Vec::new(),
  }))
}

fn sequence_call(name: &str, seq: &str) -> IrExpr {
  IrExpr::FuncCall(Box::new(FuncCall {
    name: ObjectName::simple(name),
    arg_li: vec![IrExpr::Text(LocalHipStr::from(String::from(seq)))],
    distinct: false,
    filter: None,
    order_by_li: Vec::new(),
    over: None,
  }))
}

fn item(expr: IrExpr) -> SelectItem {
  SelectItem { expr, alias: None }
}

async fn run_with_state<L: LeafBuilder + 'static>(
  plan: &PlanIr,
  leaf: L,
  state: Rc<RefCell<SequenceState>>,
  ctx: &mut ExecContext<OracleDialect, NoSysViewProvider>,
) -> Result<Vec<DataRow>, anydb_exec::Error> {
  let mut exec =
    Compiler::<OracleDialect, NoSysViewProvider, L>::new(plan, Rc::new(RefCell::new(leaf)))
      .with_sequence_state(state)
      .build_root()?;
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    out.extend(chunk.into_row_li());
  }
  Ok(out)
}

async fn run<L: LeafBuilder + 'static>(
  plan: &PlanIr,
  leaf: L,
  ctx: &mut ExecContext<OracleDialect, NoSysViewProvider>,
) -> Result<Vec<DataRow>, anydb_exec::Error> {
  let mut exec =
    Compiler::<OracleDialect, NoSysViewProvider, L>::new(plan, Rc::new(RefCell::new(leaf)))
      .build_root()?;
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    out.extend(chunk.into_row_li());
  }
  Ok(out)
}

#[test]
fn session_sequence_state_continues_across_statements() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let state = Rc::new(RefCell::new(SequenceState::new()));
    let mut ctx = ExecContext::<OracleDialect, NoSysViewProvider>::new_in(TimeoutBudget::empty())
      .with_sequence_state(Rc::clone(&state));

    let next = bind(
      &[],
      &select(vec![item(sequence_call("NEXTVAL", "SEQ"))], Vec::new()),
    );
    assert_eq!(
      run(&next, NoLeaf, &mut ctx).await?,
      vec![vec![OwnedDatum::Int8(1)]]
    );

    // `CURRVAL` in the next statement reads the value handed out before.
    let curr = bind(
      &[],
      &select(vec![item(sequence_call("CURRVAL", "SEQ"))], Vec::new()),
    );
    assert_eq!(
      run(&curr, NoLeaf, &mut ctx).await?,
      vec![vec![OwnedDatum::Int8(1)]]
    );

    // `NEXTVAL` advances monotonically instead of restarting at one.
    assert_eq!(
      run(&next, NoLeaf, &mut ctx).await?,
      vec![vec![OwnedDatum::Int8(2)]]
    );
    Ok(())
  })
}

#[test]
fn empty_text_column_reads_as_null_under_oracle() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let table_li = [table("T", 3, &[("NAME", SqlType::Text)])];
    let stmt = select(
      vec![item(IrExpr::Column {
        qualifier_li: Vec::new(),
        name: Ident::new("NAME"),
      })],
      vec![FromItem::Table {
        name: ObjectName::simple("T"),
        alias: None,
      }],
    );
    let plan = bind(&table_li, &stmt);
    let leaf = RowLeaf(
      vec![SqlType::Text],
      vec![vec![OwnedDatum::Text(LocalHipStr::from(String::from("")))]],
    );
    let mut ctx = ExecContext::<OracleDialect, NoSysViewProvider>::new_in(TimeoutBudget::empty());
    let out = run(&plan, leaf, &mut ctx).await?;
    assert_eq!(out, vec![vec![OwnedDatum::Null]]);
    Ok(())
  })
}

#[test]
fn empty_text_literal_parameter_reads_as_null_under_oracle() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut plan = PlanIr::new();
    let slot = plan.push_slot(Slot::Literal(BoundValue::Text(String::new())))?;
    let expr = plan.push_expr(
      ExprNode::Param(slot),
      ExprTy {
        sql_type: SqlType::Text,
        nullable: true,
      },
    )?;
    let name_id = plan.push_name("v")?;
    let input = plan.push_node(PlanNode::SingleRow)?;
    let start = plan.mark_project_item();
    plan.push_project_item(ProjectItem { expr, name_id })?;
    let item_li = plan.project_range_tail(start)?;
    let root = plan.push_node(PlanNode::Project { input, item_li })?;
    let plan = plan.with_root(root);
    let mut ctx = ExecContext::<OracleDialect, NoSysViewProvider>::new_in(TimeoutBudget::empty());
    let out = run(&plan, NoLeaf, &mut ctx).await?;
    assert_eq!(out, vec![vec![OwnedDatum::Null]]);
    Ok(())
  })
}

#[test]
fn compiler_sequence_state_alone_keeps_nextval_monotonic() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let state = Rc::new(RefCell::new(SequenceState::new()));
    let plan = bind(
      &[],
      &select(vec![item(sequence_call("NEXTVAL", "SEQ"))], Vec::new()),
    );
    let mut ctx = ExecContext::<OracleDialect, NoSysViewProvider>::new_in(TimeoutBudget::empty());
    assert_eq!(
      run_with_state(&plan, NoLeaf, Rc::clone(&state), &mut ctx).await?,
      vec![vec![OwnedDatum::Int8(1)]]
    );
    assert_eq!(
      run_with_state(&plan, NoLeaf, Rc::clone(&state), &mut ctx).await?,
      vec![vec![OwnedDatum::Int8(2)]]
    );
    Ok(())
  })
}
