//! Oracle `ROWNUM` bounds over the generic binder and executor.

use std::{cell::RefCell, collections::VecDeque, error, rc::Rc};

use anydb_base::{ColId, OwnedDatum, RoleId, SchemaId, TableId, TierPolicy, TimeoutBudget};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_exec::{DataRow, Error, ExecContext, LeafBuilder, PhysExec, ValuesExec, compile};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{
  BindContext, CatalogSnapshotView, IrBinder, OFFLINE_DB_ID, OFFLINE_DB_NAME, OFFLINE_ORG_ID,
  PlanId, PlanIr, PlanRef, RoleContext, SchemaMeta, TableSnapshot,
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, OracleDialect};
use anydb_sql_ir::{
  BinaryOp, FromItem, Ident, IrExpr, IrStmt, NullOrder, ObjectName, OrderByItem, QueryStmt,
  SelectCore, SelectItem, SetExpr, SortDir,
};
use hio::MockRuntime;
use hipstr::LocalHipStr;

type TestResult = Result<(), Box<dyn error::Error>>;

const SCHEMA_ID: SchemaId = SchemaId::new(2);

type FixtureSource = (Vec<SqlType>, Vec<DataRow>);

struct FixtureLeaf {
  source_li: VecDeque<FixtureSource>,
}

impl LeafBuilder<ScopedMemKvStore> for FixtureLeaf {
  fn build_leaf(
    &mut self,
    _plan: &PlanRef<'_>,
    _id: PlanId,
  ) -> anydb_exec::Result<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    let (ty, row_li) = self
      .source_li
      .pop_front()
      .ok_or(Error::Invalid("missing fixture source"))?;
    Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
      ty, row_li,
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
    org_id: OFFLINE_ORG_ID,
    db_id: OFFLINE_DB_ID,
    schema_id: SCHEMA_ID,
    table_id: TableId::new(table_id),
    name: LocalHipStr::from(String::from(name)),
    pg_oid: FIRST_USER_OID + u32::try_from(table_id).unwrap_or(1),
    phys_table_id: 4_096 + table_id as i64,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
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
    BindContext::<OracleDialect>::new(OFFLINE_ORG_ID, OFFLINE_DB_ID, OFFLINE_DB_NAME, "ALICE");
  IrBinder::<_, OracleDialect>::new(&view, ctx, RoleContext::role(RoleId::new(1)))
    .bind(stmt)
    .expect("bind statement")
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

fn item(expr: IrExpr) -> SelectItem {
  SelectItem { expr, alias: None }
}

fn query(
  item_li: Vec<SelectItem>,
  where_clause: Option<IrExpr>,
  order_by_li: Vec<OrderByItem>,
) -> IrStmt {
  IrStmt::Select(Box::new(QueryStmt {
    with: None,
    body: SetExpr::Select(Box::new(SelectCore {
      distinct: false,
      item_li,
      from_li: vec![FromItem::Table {
        name: ObjectName::simple("T"),
        alias: None,
      }],
      where_clause: where_clause.map(Box::new),
      group_by_li: Vec::new(),
      having: None,
    })),
    hierarchy: None,
    sibling_order: false,
    order_by_li,
    limit: None,
    offset: None,
    locking_li: Vec::new(),
  }))
}

async fn run(plan: &PlanIr, row_li: Vec<DataRow>) -> anydb_exec::Result<Vec<DataRow>> {
  let leaf = Rc::new(RefCell::new(FixtureLeaf {
    source_li: vec![(vec![SqlType::Int8], row_li)].into(),
  }));
  let mut exec = compile::<OracleDialect, NoSysView, ScopedMemKvStore, _>(plan, leaf)?;
  let mut ctx =
    ExecContext::<OracleDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

fn int_row(value: i64) -> DataRow {
  vec![OwnedDatum::Int8(value)]
}

#[test]
fn rownum_not_equal_stops_before_the_rejected_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let table_li = [table("T", 3, &[("ID", SqlType::Int8)])];
    let row_li: Vec<DataRow> = (1..=5).map(int_row).collect();

    let stmt = query(
      vec![item(col("ID"))],
      Some(IrExpr::Binary {
        op: BinaryOp::NotEq,
        left: Box::new(col("ROWNUM")),
        right: Box::new(int(3)),
      }),
      Vec::new(),
    );
    let plan = bind(&table_li, &stmt);
    assert_eq!(
      run(&plan, row_li.clone()).await?,
      vec![int_row(1), int_row(2)]
    );

    let first = query(
      vec![item(col("ID"))],
      Some(IrExpr::Binary {
        op: BinaryOp::NotEq,
        left: Box::new(col("ROWNUM")),
        right: Box::new(int(1)),
      }),
      Vec::new(),
    );
    let plan = bind(&table_li, &first);
    assert!(run(&plan, row_li).await?.is_empty());
    Ok(())
  }))
}

#[test]
fn rownum_in_order_by_is_assigned_before_the_sort() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let table_li = [table("T", 4, &[("ID", SqlType::Int8)])];
    let row_li: Vec<DataRow> = (1..=5).map(int_row).collect();
    let stmt = query(
      vec![item(col("ID"))],
      None,
      vec![OrderByItem {
        expr: col("ROWNUM"),
        direction: SortDir::Desc,
        null_order: NullOrder::Default,
      }],
    );
    let plan = bind(&table_li, &stmt);
    let out = run(&plan, row_li).await?;
    assert_eq!(
      out,
      vec![int_row(5), int_row(4), int_row(3), int_row(2), int_row(1),]
    );
    Ok(())
  }))
}
