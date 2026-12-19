//! Binder semantics: folding, symmetric BETWEEN, limit scope and types.

use anydb_base::{
  DatabaseId, EngineKind, Error as BaseError, OrgId, RoleId, SchemaId, ScopeId, SqlType, TableId,
};
use anydb_expr::{BinaryOp as PlanBinaryOp, ExprId, ExprNode};
use anydb_plan::{
  AggFunc, BindContext, CatalogSnapshotView, Error, IrBinder, OFFLINE_DB_NAME, PlanIr, PlanNode,
  RoleContext, SchemaMeta, SysCatalogProvider, TableSnapshot,
  opt::{LocalExec, SplitterCtx, TiKvPushdownSplitter, scope_range},
};
use anydb_sql_dialect::{
  CaseFold, DefaultNullOrder, DialectDiag, DivByZeroMode, DmlCoercion, LiteralEscape,
  MariaDbDialect, NamespaceModel, OverflowMode, PgDialect, PushdownFeature, QuoteStyle,
  SessionMode, SqlDialect, SysViewProviderSpi, TriggerOrder, TxnDdlMode,
};
use anydb_sql_ir::{
  BinaryOp, FromItem, FuncCall, Ident, IrExpr, IrStmt, JoinCondition, JoinKind, NullOrder,
  ObjectName, OrderByItem, QueryStmt, SelectCore, SelectItem, SetExpr, SortDir,
};

use crate::support::{fixture_table as table, item, schema_meta as schema};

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
        table(
          SchemaId::new(1),
          TableId::new(4),
          "bp",
          &[("c", SqlType::Bpchar)],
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

fn bind<D: SqlDialect>(fixture: &Fixture, db_name: &str, stmt: &IrStmt) -> Result<PlanIr, Error> {
  let ctx = BindContext::<D>::new(OrgId::new(1), DatabaseId::new(1), db_name, "alice");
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
fn bpchar_comparison_trims_trailing_spaces() {
  let fixture = Fixture::new();
  let stmt = query(
    vec![item(column("c"))],
    "bp",
    Some(Box::new(IrExpr::Binary {
      op: BinaryOp::Eq,
      left: Box::new(column("c")),
      right: Box::new(IrExpr::Text("x".into())),
    })),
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
  let ExprNode::Binary { op, left, right } = plan.expr_node_li[pred.index()].clone() else {
    panic!("filter must be a binary comparison");
  };
  assert_eq!(op, PlanBinaryOp::Eq);
  assert!(
    matches!(plan.expr_node_li[left.index()], ExprNode::FuncCall { id, .. } if id == anydb_expr::FuncId::Rtrim),
    "bpchar operand must be right-trimmed before comparison"
  );
  let _ = right;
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
  assert!(matches!(err, Error::UndefinedColumn { name } if name.as_ref() == "id"));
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

  fn is_org_scope_view(view_id: u32) -> bool {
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
    BindContext::<MariaDbDialect>::new(OrgId::new(1), DatabaseId::new(1), "public", "alice");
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
  assert_eq!(scan.db_filter, None, "org-wide views span databases");
}

/// MariaDB policy with case-insensitive relation names.
///
/// No shipped dialect pairs a case-preserving fold with case-insensitive
/// table lookup, so this marker supplies that combination for binding checks.
struct CaseInsensitiveTableDialect;

impl SqlDialect for CaseInsensitiveTableDialect {
  const KIND: EngineKind = MariaDbDialect::KIND;
  const QUOTE_STYLE: QuoteStyle = MariaDbDialect::QUOTE_STYLE;
  const UNQUOTED_FOLD: CaseFold = MariaDbDialect::UNQUOTED_FOLD;
  const TABLE_CASE_SENSITIVE: bool = false;
  const COLUMN_CASE_SENSITIVE: bool = MariaDbDialect::COLUMN_CASE_SENSITIVE;
  const EMPTY_STR_IS_NULL: bool = MariaDbDialect::EMPTY_STR_IS_NULL;
  const CONCAT_NULL_PROPAGATES: bool = MariaDbDialect::CONCAT_NULL_PROPAGATES;
  const CONCAT_FN_NULL_PROPAGATES: bool = MariaDbDialect::CONCAT_FN_NULL_PROPAGATES;
  const IMPLICIT_SYS_COL_LI: &'static [&'static str] = MariaDbDialect::IMPLICIT_SYS_COL_LI;
  const LITERAL_ESCAPE: LiteralEscape = MariaDbDialect::LITERAL_ESCAPE;
  const INT_AS_BOOL: bool = MariaDbDialect::INT_AS_BOOL;
  const AVG_INT_SCALE: u8 = MariaDbDialect::AVG_INT_SCALE;
  const BOOL_TEXT: (&'static str, &'static str) = MariaDbDialect::BOOL_TEXT;
  const FLOAT_NAN_HIGH: bool = MariaDbDialect::FLOAT_NAN_HIGH;
  const TRIGGER_ORDER: TriggerOrder = MariaDbDialect::TRIGGER_ORDER;
  const ASC_DEFAULT_NULL: DefaultNullOrder = MariaDbDialect::ASC_DEFAULT_NULL;
  const DESC_DEFAULT_NULL: DefaultNullOrder = MariaDbDialect::DESC_DEFAULT_NULL;
  const NAMESPACE_MODEL: NamespaceModel = MariaDbDialect::NAMESPACE_MODEL;
  const TXN_DDL_MODE: TxnDdlMode = MariaDbDialect::TXN_DDL_MODE;
  const DIV_BY_ZERO: DivByZeroMode = MariaDbDialect::DIV_BY_ZERO;
  const OVERFLOW_MODE: OverflowMode = MariaDbDialect::OVERFLOW_MODE;
  const DML_OVERFLOW_MODE: DmlCoercion = MariaDbDialect::DML_OVERFLOW_MODE;

  fn tikv_pushdown_safe(feature: PushdownFeature, mode: SessionMode) -> bool {
    MariaDbDialect::tikv_pushdown_safe(feature, mode)
  }

  fn map_error(err: &BaseError) -> DialectDiag {
    MariaDbDialect::map_error(err)
  }
}

fn output_name_li(plan: &PlanIr) -> Vec<&str> {
  let plan = plan.as_ref();
  (0..plan.output_li.len())
    .filter_map(|index| plan.output_name(index))
    .collect()
}

#[test]
fn using_join_hides_right_column_under_case_insensitive_columns() {
  let fixture = Fixture::new();
  let stmt = IrStmt::Select(Box::new(QueryStmt {
    body: SetExpr::Select(Box::new(SelectCore {
      item_li: vec![item(IrExpr::Star)],
      from_li: vec![FromItem::Join {
        kind: JoinKind::Inner,
        left: Box::new(FromItem::Table {
          name: ObjectName::simple("t"),
          alias: None,
        }),
        right: Box::new(FromItem::Table {
          name: ObjectName::simple("np"),
          alias: None,
        }),
        condition: JoinCondition::Using(vec![Ident::new("ID")]),
      }],
      ..SelectCore::default()
    })),
    ..QueryStmt::default()
  }));
  // `USING (ID)` folds to `ID` while the right column is stored as `id`; the
  // case-insensitive column rule must still hide the right copy from `*`.
  let plan = bind::<MariaDbDialect>(&fixture, "public", &stmt).expect("bind");
  assert_eq!(output_name_li(&plan), ["ID", "name"]);
}

#[test]
fn qualified_star_matches_alias_under_case_insensitive_tables() {
  let fixture = Fixture::new();
  let stmt = IrStmt::Select(Box::new(QueryStmt {
    body: SetExpr::Select(Box::new(SelectCore {
      item_li: vec![item(IrExpr::QualifiedStar {
        qualifier_li: vec![Ident::new("t")],
      })],
      from_li: vec![FromItem::Table {
        name: ObjectName::simple("t"),
        alias: Some(Ident::new("T")),
      }],
      ..SelectCore::default()
    })),
    ..QueryStmt::default()
  }));
  // `t.*` must match the alias `T` because relation lookup ignores case.
  let plan = bind::<CaseInsensitiveTableDialect>(&fixture, "public", &stmt).expect("bind");
  assert_eq!(output_name_li(&plan), ["ID", "name"]);
}

#[test]
fn aggregate_name_table_resolves_bit_xor() {
  assert_eq!(AggFunc::from_name("bit_xor"), Some(AggFunc::BitXor));
  assert_eq!(AggFunc::from_name("BIT_XOR"), Some(AggFunc::BitXor));
  assert_eq!(AggFunc::BitXor.name(), "bit_xor");
}
