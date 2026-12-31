//! Oracle built-in functions through the full binder, compiler and executor.

use std::{cell::RefCell, collections::VecDeque, rc::Rc};

use anydb_base::{ColId, OwnedDatum, RoleId, SchemaId, TableId, TierPolicy, TimeoutBudget};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_exec::{
  DataRow, Error as ExecError, ExecContext, LeafBuilder, PhysExec, ValuesExec, compile,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{
  BindContext, CatalogSnapshotView, Error as PlanError, IrBinder, OFFLINE_DB_ID, OFFLINE_DB_NAME,
  OFFLINE_ORG_ID, PlanId, PlanIr, PlanRef, RoleContext, SchemaMeta, TableSnapshot,
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, OracleDialect};
use anydb_sql_ir::{
  FromItem, FuncCall, Ident, IrExpr, IrStmt, NullOrder, ObjectName, OrderByItem, QueryStmt,
  SelectCore, SelectItem, SetExpr, SortDir, TypeName,
};
use hio::MockRuntime;
use hipstr::LocalHipStr;

/// Output schema and literal rows of one fixture scan.
type FixtureSource = (Vec<SqlType>, Vec<DataRow>);

const SCHEMA_ID: SchemaId = SchemaId::new(2);

/// Literal-row scan sources handed to storage leaves in build order.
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
      .ok_or(ExecError::Invalid("missing fixture source"))?;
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
  let meta = TableMeta {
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

fn bind(table_li: &[TableSnapshot], stmt: &IrStmt) -> Result<PlanIr, PlanError> {
  let schema_li = [schema()];
  let view = CatalogSnapshotView::new(&[], &schema_li, table_li, &[], &[]);
  let ctx =
    BindContext::<OracleDialect>::new(OFFLINE_ORG_ID, OFFLINE_DB_ID, OFFLINE_DB_NAME, "ALICE");
  IrBinder::<_, OracleDialect>::new(&view, ctx, RoleContext::role(RoleId::new(1))).bind(stmt)
}

fn text(value: &str) -> IrExpr {
  IrExpr::Text(LocalHipStr::from(String::from(value)))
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

fn agg_call(name: &str, arg_li: Vec<IrExpr>, order_expr: IrExpr) -> IrExpr {
  IrExpr::FuncCall(Box::new(FuncCall {
    name: ObjectName::simple(name),
    arg_li,
    distinct: false,
    filter: None,
    order_by_li: vec![OrderByItem {
      expr: order_expr,
      direction: SortDir::Asc,
      null_order: NullOrder::Default,
    }],
    over: None,
  }))
}

fn cast(value: IrExpr, to: SqlType) -> IrExpr {
  IrExpr::Cast {
    expr: Box::new(value),
    to: Box::new(TypeName::named(to, "DATE")),
    implicit: false,
  }
}

fn item(expr: IrExpr) -> SelectItem {
  SelectItem { expr, alias: None }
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
  order_by_li: Vec<OrderByItem>,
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
    order_by_li,
    limit: None,
    offset: None,
    locking_li: Vec::new(),
  }
}

fn select(stmt: QueryStmt) -> IrStmt {
  IrStmt::Select(Box::new(stmt))
}

async fn run_plan(
  plan: &PlanIr,
  ty: Vec<SqlType>,
  row_li: Vec<DataRow>,
) -> Result<Vec<DataRow>, ExecError> {
  run_plan_multi(plan, vec![(ty, row_li)]).await
}

async fn run_plan_multi(
  plan: &PlanIr,
  source_li: Vec<FixtureSource>,
) -> Result<Vec<DataRow>, ExecError> {
  let leaf = Rc::new(RefCell::new(FixtureLeaf {
    source_li: source_li.into(),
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

fn text_row(value_li: &[&str]) -> DataRow {
  value_li
    .iter()
    .map(|value| OwnedDatum::Text((*value).into()))
    .collect()
}

#[test]
fn null_string_and_session_builtins() {
  let rt = MockRuntime::new().expect("runtime");
  rt.block_on(Box::pin(async {
    let stmt = select(query(
      vec![
        item(call("NVL", vec![IrExpr::Null, int(5)])),
        item(call("NVL2", vec![IrExpr::Null, text("yes"), text("no")])),
        item(call(
          "DECODE",
          vec![int(2), int(1), text("one"), int(2), text("two")],
        )),
        item(call("SUBSTR", vec![text("abcdef"), int(-2), int(1)])),
        item(call("INSTR", vec![text("abcabc"), text("b"), int(-1)])),
        item(call(
          "SYS_CONTEXT",
          vec![text("USERENV"), text("CURRENT_USER")],
        )),
      ],
      Vec::new(),
      None,
      Vec::new(),
    ));
    let plan = bind(&[], &stmt).expect("bind");
    let out = run_plan(&plan, Vec::new(), Vec::new())
      .await
      .expect("execute");
    let expected = vec![vec![
      OwnedDatum::Int4(5),
      OwnedDatum::Text("no".into()),
      OwnedDatum::Text("two".into()),
      OwnedDatum::Text("e".into()),
      OwnedDatum::Int4(5),
      OwnedDatum::Text("ALICE".into()),
    ]];
    assert_eq!(out, expected);
  }))
}

#[test]
fn sysdate_user_and_uid_are_niladic() {
  let rt = MockRuntime::new().expect("runtime");
  rt.block_on(Box::pin(async {
    let stmt = select(query(
      vec![
        item(call("SYSDATE", Vec::new())),
        item(call("SYSTIMESTAMP", Vec::new())),
        item(call("USER", Vec::new())),
        item(call("UID", Vec::new())),
      ],
      Vec::new(),
      None,
      Vec::new(),
    ));
    let plan = bind(&[], &stmt).expect("bind");
    let out = run_plan(&plan, Vec::new(), Vec::new())
      .await
      .expect("execute");
    let row = out.first().expect("one row");
    assert!(matches!(row[0], OwnedDatum::Date(day) if day > 0));
    assert!(matches!(row[1], OwnedDatum::Timestamp(_)));
    assert_eq!(row[2], OwnedDatum::Text("ALICE".into()));
    assert_eq!(row[3], OwnedDatum::Int4(1));
  }))
}

#[test]
fn conversion_date_and_regex_builtins() {
  let rt = MockRuntime::new().expect("runtime");
  rt.block_on(Box::pin(async {
    let stmt = select(query(
      vec![
        item(call(
          "TO_CHAR",
          vec![
            call("TO_DATE", vec![text("2024-01-15"), text("YYYY-MM-DD")]),
            text("YYYY/MM/DD"),
          ],
        )),
        item(call(
          "TO_CHAR",
          vec![
            call(
              "ADD_MONTHS",
              vec![cast(text("2024-01-31"), SqlType::Date), int(1)],
            ),
            text("YYYY-MM-DD"),
          ],
        )),
        item(call(
          "MONTHS_BETWEEN",
          vec![
            cast(text("2024-03-15"), SqlType::Date),
            cast(text("2024-01-15"), SqlType::Date),
          ],
        )),
        item(call(
          "TO_CHAR",
          vec![
            call(
              "TRUNC",
              vec![cast(text("2024-05-17"), SqlType::Timestamp), text("MM")],
            ),
            text("YYYY-MM-DD"),
          ],
        )),
        item(call(
          "REGEXP_REPLACE",
          vec![text("a1b2"), text("[0-9]"), text("#")],
        )),
        item(call(
          "REGEXP_SUBSTR",
          vec![text("a1b22"), text("[0-9]+"), int(1), int(2)],
        )),
        item(call("TO_NUMBER", vec![text("1,234.50"), text("9,999.99")])),
      ],
      Vec::new(),
      None,
      Vec::new(),
    ));
    let plan = bind(&[], &stmt).expect("bind");
    let out = run_plan(&plan, Vec::new(), Vec::new())
      .await
      .expect("execute");
    let row = out.first().expect("one row");
    assert_eq!(row[0], OwnedDatum::Text("2024/01/15".into()));
    assert_eq!(row[1], OwnedDatum::Text("2024-02-29".into()));
    assert_eq!(row[2], OwnedDatum::Float8(2.0));
    assert_eq!(row[3], OwnedDatum::Text("2024-05-01".into()));
    assert_eq!(row[4], OwnedDatum::Text("a#b#".into()));
    assert_eq!(row[5], OwnedDatum::Text("22".into()));
    let OwnedDatum::Numeric(value) = &row[6] else {
      panic!("expected numeric");
    };
    assert_eq!(value.to_f64_lossy(), Some(1234.5));
  }))
}

#[test]
fn listagg_sorts_and_skips_nulls() {
  let rt = MockRuntime::new().expect("runtime");
  rt.block_on(Box::pin(async {
    let table_li = [table("T", 31, &[("X", SqlType::Text)])];
    let mut row_li = vec![text_row(&["b"]), text_row(&["a"]), vec![OwnedDatum::Null]];
    row_li.push(text_row(&["c"]));

    let stmt = select(query(
      vec![item(agg_call(
        "LISTAGG",
        vec![col("X"), text(",")],
        col("X"),
      ))],
      vec![table_from("T")],
      None,
      Vec::new(),
    ));
    let plan = bind(&table_li, &stmt).expect("bind");
    let out = run_plan(&plan, vec![SqlType::Text], row_li.clone())
      .await
      .expect("execute");
    assert_eq!(out, vec![text_row(&["a,b,c"])]);

    let stmt = select(query(
      vec![item(agg_call("LISTAGG", vec![col("X")], col("X")))],
      vec![table_from("T")],
      None,
      Vec::new(),
    ));
    let plan = bind(&table_li, &stmt).expect("bind");
    let out = run_plan(&plan, vec![SqlType::Text], row_li)
      .await
      .expect("execute");
    assert_eq!(out, vec![text_row(&["abc"])]);

    let distinct = IrExpr::FuncCall(Box::new(FuncCall {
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
    let stmt = select(query(
      vec![item(distinct)],
      vec![table_from("T")],
      None,
      Vec::new(),
    ));
    let plan = bind(&table_li, &stmt).expect("bind");
    let dup_li = vec![text_row(&["b"]), text_row(&["a"]), text_row(&["a"])];
    let out = run_plan(&plan, vec![SqlType::Text], dup_li)
      .await
      .expect("execute");
    assert_eq!(out, vec![text_row(&["a,b"])]);
  }))
}

#[test]
fn contains_scores_relevance() {
  let rt = MockRuntime::new().expect("runtime");
  rt.block_on(Box::pin(async {
    let doc = "the quick brown fox jumps over the lazy dog";
    let stmt = select(query(
      vec![
        item(call("CONTAINS", vec![text(doc), text("quick AND fox")])),
        item(call("CONTAINS", vec![text(doc), text("zebra")])),
        item(call("CONTAINS", vec![text(doc), text("\"brown fox\"")])),
      ],
      Vec::new(),
      None,
      Vec::new(),
    ));
    let plan = bind(&[], &stmt).expect("bind");
    let out = run_plan(&plan, Vec::new(), Vec::new())
      .await
      .expect("execute");
    let row = out.first().expect("one row");
    let score = |index: usize| match row[index] {
      OwnedDatum::Int4(value) => value,
      _ => panic!("expected an integer score"),
    };
    assert!(score(0) > 0);
    assert_eq!(score(1), 0);
    assert!(score(2) > 0);
  }))
}
