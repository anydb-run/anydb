//! Binder semantics: folding, symmetric BETWEEN, limit scope and types.

use anydb_base::{DatabaseId, RoleId, SchemaId, ScopeId, SqlType, TableId, TenantId};
use anydb_expr::{BinaryOp as PlanBinaryOp, ExprId, ExprNode};
use anydb_plan::{
  BindContext, CatalogSnapshotView, Error, IrBinder, OFFLINE_DB_ID, OFFLINE_DB_NAME,
  OFFLINE_TENANT_ID, PlanIr, PlanNode, RoleContext, SchemaMeta, SysCatalogProvider, TableSnapshot,
  opt::{LocalExec, SplitterCtx, TiKvPushdownSplitter, scope_range},
  test_support::{SharedTableSpec, shared_table},
};
use anydb_sql_dialect::{MariaDbDialect, PgDialect, SqlDialect, SysViewProviderSpi};
use anydb_sql_ir::{
  BinaryOp, FromItem, FuncCall, Ident, IrExpr, IrStmt, NullOrder, ObjectName, OrderByItem,
  QueryStmt, SelectCore, SelectItem, SetExpr, SortDir,
};
use hipstr::LocalHipStr;

fn hip(text: &str) -> LocalHipStr<'static> {
  LocalHipStr::from(String::from(text))
}

fn schema(schema_id: SchemaId, name: &str) -> SchemaMeta {
  SchemaMeta {
    schema_id,
    db_id: OFFLINE_DB_ID,
    name: hip(name),
    owner_role_id: RoleId::new(1),
  }
}

fn table(
  schema_id: SchemaId,
  table_id: TableId,
  name: &str,
  col_li: &[(&str, SqlType)],
) -> TableSnapshot {
  shared_table(SharedTableSpec {
    tenant_id: OFFLINE_TENANT_ID,
    db_id: OFFLINE_DB_ID,
    schema_id,
    table_id,
    name,
    scope_id: ScopeId::new(7),
    phys_table_id: 1_024 + table_id.get() as i64,
    col_li,
  })
}

struct Fixture {
  schema_li: Vec<SchemaMeta>,
  table_li: Vec<TableSnapshot>,
}

impl Fixture {
  fn new() -> Self {
    Self {
      schema_li: vec![schema(SchemaId::new(1), "public")],
      table_li: vec![
        table(
          SchemaId::new(1),
          TableId::new(1),
          "t",
          &[("ID", SqlType::Int8), ("name", SqlType::Text)],
        ),
        table(
          SchemaId::new(1),
          TableId::new(2),
          "np",
          &[("id", SqlType::Int8)],
        ),
        table(
          SchemaId::new(1),
          TableId::new(3),
          "nums",
          &[
            ("i4", SqlType::Int4),
            ("u4", SqlType::Uint4),
            ("n", SqlType::Numeric),
          ],
        ),
      ],
    }
  }

  fn view(&self) -> CatalogSnapshotView<'_> {
    CatalogSnapshotView::new(&[], &self.schema_li, &self.table_li, &[], &[])
  }
}

fn column(name: &str) -> IrExpr {
  IrExpr::Column {
    qualifier_li: Vec::new(),
    name: Ident::new(name),
  }
}

fn query(
  item_li: Vec<SelectItem>,
  from: &str,
  where_clause: Option<Box<IrExpr>>,
  order_by_li: Vec<OrderByItem>,
  limit: Option<Box<IrExpr>>,
) -> IrStmt {
  IrStmt::Select(Box::new(QueryStmt {
    body: SetExpr::Select(Box::new(SelectCore {
      item_li,
      from_li: vec![FromItem::Table {
        name: ObjectName::simple(from),
        alias: None,
      }],
      where_clause,
      ..SelectCore::default()
    })),
    order_by_li,
    limit,
    ..QueryStmt::default()
  }))
}

fn item(expr: IrExpr) -> SelectItem {
  SelectItem { expr, alias: None }
}

fn bind<D: SqlDialect>(fixture: &Fixture, db_name: &str, stmt: &IrStmt) -> Result<PlanIr, Error> {
  let ctx = BindContext::<D>::new(TenantId::new(1), DatabaseId::new(1), db_name, "alice");
  IrBinder::<_, D>::new(&fixture.view(), ctx, RoleContext::role(RoleId::new(1))).bind(stmt)
}

#[test]
fn preserve_case_dialect_resolves_lowercase_column_and_function() {
  let fixture = Fixture::new();
  let stmt = query(
    vec![item(IrExpr::FuncCall(Box::new(FuncCall {
      name: ObjectName::simple("LOWER"),
      arg_li: vec![column("name")],
      distinct: false,
      filter: None,
      order_by_li: Vec::new(),
      over: None,
    })))],
    "t",
    None,
    Vec::new(),
    None,
  );
  let plan = bind::<MariaDbDialect>(&fixture, "public", &stmt).expect("bind");
  let func = plan
    .expr_node_li
    .iter()
    .position(|node| matches!(node, ExprNode::FuncCall { .. }))
    .and_then(|index| plan.func_name(ExprId(index as u32)))
    .expect("canonical function name");
  assert_eq!(func, "lower");
}

#[test]
fn symmetric_between_expands_both_bound_orders() {
  let fixture = Fixture::new();
  let between = IrExpr::Between {
    expr: Box::new(column("ID")),
    low: Box::new(IrExpr::Int(1)),
    high: Box::new(IrExpr::Int(5)),
    negated: false,
    symmetric: true,
  };
  let stmt = query(
    vec![item(column("ID"))],
    "t",
    Some(Box::new(between)),
    Vec::new(),
    None,
  );
  let plan = bind::<PgDialect>(&fixture, OFFLINE_DB_NAME, &stmt).expect("bind");
  let pred = plan.node_li.iter().find_map(|node| match node {
    PlanNode::Filter { pred, .. } => Some(*pred),
    _ => None,
  });
  let Some(pred) = pred else {
    panic!("missing filter");
  };
  let ExprNode::Or(left, right) = plan.expr_node_li[pred.index()].clone() else {
    panic!("symmetric BETWEEN must be a union of both orders");
  };
  for arm in [left, right] {
    assert!(matches!(plan.expr_node_li[arm.index()], ExprNode::And(..)));
  }
}

#[test]
fn limit_and_offset_bind_in_an_empty_scope() {
  let fixture = Fixture::new();
  let stmt = query(
    vec![item(column("ID"))],
    "t",
    None,
    Vec::new(),
    Some(Box::new(column("ID"))),
  );
  let err = bind::<PgDialect>(&fixture, OFFLINE_DB_NAME, &stmt).expect_err("column limit");
  assert!(matches!(err, Error::UndefinedColumn { name } if name == "id"));
}

#[test]
fn mixed_integer_arithmetic_widens_signedness() {
  let fixture = Fixture::new();
  let expr = IrExpr::Binary {
    op: BinaryOp::Add,
    left: Box::new(column("i4")),
    right: Box::new(column("u4")),
  };
  let stmt = query(vec![item(expr)], "nums", None, Vec::new(), None);
  let plan = bind::<PgDialect>(&fixture, OFFLINE_DB_NAME, &stmt).expect("bind");
  let ty = plan
    .expr_node_li
    .iter()
    .enumerate()
    .find_map(|(index, node)| {
      matches!(
        node,
        ExprNode::Binary {
          op: PlanBinaryOp::Add,
          ..
        }
      )
      .then(|| plan.expr_ty(ExprId(index as u32)))
    })
    .expect("sum expression");
  assert_eq!(ty.sql_type, SqlType::Int8);

  let expr = IrExpr::Binary {
    op: BinaryOp::Add,
    left: Box::new(column("n")),
    right: Box::new(column("i4")),
  };
  let stmt = query(vec![item(expr)], "nums", None, Vec::new(), None);
  let plan = bind::<PgDialect>(&fixture, OFFLINE_DB_NAME, &stmt).expect("bind");
  let ty = plan
    .expr_node_li
    .iter()
    .enumerate()
    .find_map(|(index, node)| {
      matches!(
        node,
        ExprNode::Binary {
          op: PlanBinaryOp::Add,
          ..
        }
      )
      .then(|| plan.expr_ty(ExprId(index as u32)))
    })
    .expect("numeric sum expression");
  assert_eq!(ty.sql_type, SqlType::Numeric);
}

#[test]
fn unsigned_operand_promotes_beyond_the_signed_width() {
  let mut fixture = Fixture::new();
  fixture.table_li.push(table(
    SchemaId::new(1),
    TableId::new(4),
    "wide",
    &[("i4", SqlType::Int4), ("u8", SqlType::Uint8)],
  ));
  let expr = IrExpr::Binary {
    op: BinaryOp::Add,
    left: Box::new(column("i4")),
    right: Box::new(column("u8")),
  };
  let stmt = query(vec![item(expr)], "wide", None, Vec::new(), None);
  let plan = bind::<PgDialect>(&fixture, OFFLINE_DB_NAME, &stmt).expect("bind");
  let ty = plan
    .expr_node_li
    .iter()
    .enumerate()
    .find_map(|(index, node)| {
      matches!(
        node,
        ExprNode::Binary {
          op: PlanBinaryOp::Add,
          ..
        }
      )
      .then(|| plan.expr_ty(ExprId(index as u32)))
    })
    .expect("wide sum expression");
  assert_eq!(ty.sql_type, SqlType::Int128);
}

#[test]
fn table_without_primary_key_keeps_its_range_and_sort() {
  let fixture = Fixture::new();
  let stmt = query(
    vec![item(column("id"))],
    "np",
    None,
    vec![OrderByItem {
      expr: column("id"),
      direction: SortDir::Asc,
      null_order: NullOrder::Default,
    }],
    None,
  );
  let plan = bind::<PgDialect>(&fixture, OFFLINE_DB_NAME, &stmt).expect("bind");
  let scan = plan.node_li.iter().find_map(|node| match node {
    PlanNode::Scan(scan) => Some(scan),
    _ => None,
  });
  let scan = scan.expect("missing scan");
  assert_eq!(scan.key_slot, None);
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default())
    .split(plan.root())
    .expect("split");
  assert_eq!(split.range_li, vec![scope_range(ScopeId::new(7))]);
  assert!(split.has_local(|local| matches!(local, LocalExec::Sort)));
}

struct TestSys;

impl SysViewProviderSpi for TestSys {
  fn is_system_schema(schema: &str) -> bool {
    schema.eq_ignore_ascii_case("mysql")
  }

  fn implicit_system_schema() -> Option<&'static str> {
    Some("mysql")
  }

  fn system_schema_id() -> SchemaId {
    SchemaId::new(999)
  }

  fn system_schema_name() -> &'static str {
    "mysql"
  }

  fn is_system_relation(schema: &str, name: &str) -> bool {
    schema.eq_ignore_ascii_case("mysql") && name.eq_ignore_ascii_case("user")
  }

  fn is_billing_view(_view_id: u32) -> bool {
    false
  }

  fn is_tenant_scope_view(view_id: u32) -> bool {
    view_id == 42
  }

  fn is_readonly_system_id(_id: u32) -> bool {
    true
  }
}

impl SysCatalogProvider for TestSys {
  fn relation(schema: &str, name: &str) -> Option<TableSnapshot> {
    if !Self::is_system_relation(schema, name) {
      return None;
    }
    let mut table = table(
      SchemaId::new(999),
      TableId::new(9),
      "user",
      &[("user", SqlType::Text)],
    );
    table.meta.pg_oid = 42;
    Some(table)
  }
}

#[test]
fn non_postgres_system_schema_routes_to_the_provider() {
  let fixture = Fixture::new();
  let stmt = query(vec![item(column("user"))], "user", None, Vec::new(), None);
  let ctx =
    BindContext::<MariaDbDialect>::new(TenantId::new(1), DatabaseId::new(1), "public", "alice");
  let plan = IrBinder::<_, MariaDbDialect, TestSys>::new(
    &fixture.view(),
    ctx,
    RoleContext::role(RoleId::new(1)),
  )
  .bind(&stmt)
  .expect("bind system relation");
  let scan = plan
    .node_li
    .iter()
    .find_map(|node| match node {
      PlanNode::SysViewScan(scan) => Some(scan),
      _ => None,
    })
    .expect("system view scan");
  assert_eq!(scan.view_id, 42);
  assert_eq!(scan.db_filter, None, "tenant-wide views span databases");
}
