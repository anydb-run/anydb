//! Three-valued `INSERT ALL` / `INSERT FIRST` guard semantics.
//!
//! A `NULL` condition is "not matched", so a later `WHEN` or `ELSE` arm must
//! still see the row. The parser encodes that complement as
//! `condition IS DISTINCT FROM TRUE`, which this test exercises end to end.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{ColId, OwnedDatum, RoleId, SchemaId, TableId, TierPolicy, TimeoutBudget};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_exec::{DataRow, ExecContext, LeafBuilder, PhysExec, ValuesExec, compile};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{
  BindContext, CatalogSnapshotView, IrBinder, OFFLINE_DB_ID, OFFLINE_DB_NAME, OFFLINE_ORG_ID,
  PlanId, PlanIr, PlanRef, RoleContext, SchemaMeta, TableSnapshot,
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, OracleDialect};
use anydb_sql_ir::{
  BinaryOp, FromItem, Ident, IrExpr, IrStmt, ObjectName, QueryStmt, SelectCore, SelectItem, SetExpr,
};
use hio::MockRuntime;
use hipstr::LocalHipStr;

type TestResult = Result<(), Box<dyn error::Error>>;

const SCHEMA_ID: SchemaId = SchemaId::new(2);

struct FixtureLeaf {
  ty: Vec<SqlType>,
  row_li: Vec<DataRow>,
}

impl LeafBuilder<ScopedMemKvStore> for FixtureLeaf {
  fn build_leaf(
    &mut self,
    _plan: &PlanRef<'_>,
    _id: PlanId,
  ) -> anydb_exec::Result<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
      self.ty.clone(),
      self.row_li.clone(),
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

#[test]
fn else_guard_keeps_rows_whose_when_condition_is_null() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let table_li = [table("SRC", 20, &[("X", SqlType::Int8)])];
    let column = IrExpr::Column {
      qualifier_li: Vec::new(),
      name: Ident::new("X"),
    };
    // `ELSE` reaches a row when every earlier `WHEN` is not `TRUE`; a `NULL`
    // condition must therefore pass.
    let guard = IrExpr::Binary {
      op: BinaryOp::IsDistinctFrom,
      left: Box::new(IrExpr::Binary {
        op: BinaryOp::Gt,
        left: Box::new(column.clone()),
        right: Box::new(IrExpr::Int(10)),
      }),
      right: Box::new(IrExpr::Bool(true)),
    };
    let stmt = IrStmt::Select(Box::new(QueryStmt {
      with: None,
      body: SetExpr::Select(Box::new(SelectCore {
        distinct: false,
        item_li: vec![SelectItem {
          expr: column,
          alias: None,
        }],
        from_li: vec![FromItem::Table {
          name: ObjectName::simple("SRC"),
          alias: None,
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
    }));
    let plan = bind(&table_li, &stmt);
    let leaf = Rc::new(RefCell::new(FixtureLeaf {
      ty: vec![SqlType::Int8],
      row_li: vec![
        vec![OwnedDatum::Int8(5)],
        vec![OwnedDatum::Int8(15)],
        vec![OwnedDatum::Null],
      ],
    }));
    let mut exec = compile::<OracleDialect, NoSysView, ScopedMemKvStore, _>(&plan, leaf)?;
    let mut ctx =
      ExecContext::<OracleDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut out = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      out.extend(chunk.row_iter());
    }
    assert_eq!(out, vec![vec![OwnedDatum::Int8(5)], vec![OwnedDatum::Null]]);
    Ok(())
  }))
}
