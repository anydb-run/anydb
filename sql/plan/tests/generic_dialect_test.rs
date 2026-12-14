//! `IrBinder<D>` and `TiKvPushdownSplitter<D>` across the three SQL dialects.

mod support;

use anydb_base::{DatabaseId, RoleId, SchemaId, ScopeId, SqlType, TableId, TenantId};
use anydb_plan::{
  BindContext, CatalogSnapshotView, Error, IrBinder, OFFLINE_DB_ID, OFFLINE_DB_NAME,
  OFFLINE_TENANT_ID, PlanIr, PlanNode, RoleContext, SchemaMeta, TableSnapshot,
  opt::{LocalExec, PushdownPlan, SplitterCtx, TiKvExec, TiKvPushdownSplitter},
};
use anydb_sql_dialect::{MariaDbDialect, OracleDialect, PgDialect, SqlDialect};
use anydb_sql_ir::{
  BinaryOp, FromItem, Ident, IrExpr, IrStmt, JoinCondition, JoinKind, NullOrder, ObjectName,
  OrderByItem, QueryStmt, SelectCore, SelectItem, SetExpr, SortDir,
};
use hipstr::LocalHipStr;
use support::{SharedTableSpec, shared_table};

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

/// Catalog with a lower-case PostgreSQL relation and an upper-case Oracle one.
struct Fixture {
  schema_li: Vec<SchemaMeta>,
  table_li: Vec<TableSnapshot>,
}

impl Fixture {
  fn new() -> Self {
    Self {
      schema_li: vec![
        schema(SchemaId::new(1), "public"),
        schema(SchemaId::new(2), "ALICE"),
      ],
      table_li: vec![
        table(
          SchemaId::new(1),
          TableId::new(1),
          "t",
          &[("id", SqlType::Int8), ("name", SqlType::Text)],
        ),
        table(
          SchemaId::new(2),
          TableId::new(2),
          "T",
          &[("ID", SqlType::Int8), ("NAME", SqlType::Text)],
        ),
        table(
          SchemaId::new(1),
          TableId::new(3),
          "a",
          &[("x", SqlType::Int8)],
        ),
        table(
          SchemaId::new(1),
          TableId::new(4),
          "b",
          &[("x", SqlType::Int8)],
        ),
        table(
          SchemaId::new(1),
          TableId::new(5),
          "rt",
          &[("rownum", SqlType::Int8), ("level", SqlType::Int8)],
        ),
      ],
    }
  }

  fn view(&self) -> CatalogSnapshotView<'_> {
    CatalogSnapshotView::new(&[], &self.schema_li, &self.table_li, &[], &[])
  }
}

fn select(order: bool) -> IrStmt {
  IrStmt::Select(Box::new(QueryStmt {
    body: SetExpr::Select(Box::new(SelectCore {
      item_li: vec![SelectItem {
        expr: IrExpr::Column {
          qualifier_li: Vec::new(),
          name: Ident::new("id"),
        },
        alias: None,
      }],
      from_li: vec![FromItem::Table {
        name: ObjectName::simple("t"),
        alias: None,
      }],
      ..SelectCore::default()
    })),
    order_by_li: if order {
      vec![OrderByItem {
        expr: IrExpr::Column {
          qualifier_li: Vec::new(),
          name: Ident::new("id"),
        },
        direction: SortDir::Asc,
        null_order: NullOrder::Default,
      }]
    } else {
      Vec::new()
    },
    ..QueryStmt::default()
  }))
}

fn ctx<D: SqlDialect>(db_name: &str, user: &str) -> BindContext<D> {
  BindContext::new(TenantId::new(1), DatabaseId::new(1), db_name, user)
}

fn bind<D: SqlDialect>(
  fixture: &Fixture,
  ctx: BindContext<D>,
  stmt: &IrStmt,
) -> Result<PlanIr, Error> {
  IrBinder::<_, D>::new(&fixture.view(), ctx, RoleContext::role(RoleId::new(1))).bind(stmt)
}

fn sort_null_order(plan: &PlanIr) -> NullOrder {
  let sort = plan
    .node_li
    .iter()
    .find_map(|node| match node {
      PlanNode::Sort { key_li, .. } => plan.sort_key_li.get(key_li.start as usize),
      _ => None,
    })
    .expect("sort node");
  sort.null_order
}

#[test]
fn identifier_folding_and_namespace_models_resolve_each_table() {
  let fixture = Fixture::new();
  let pg =
    bind::<PgDialect>(&fixture, ctx(OFFLINE_DB_NAME, "alice"), &select(false)).expect("pg bind");
  assert!(matches!(pg.node_li.first(), Some(PlanNode::Scan(_))));

  let maria =
    bind::<MariaDbDialect>(&fixture, ctx("public", "alice"), &select(false)).expect("mariadb bind");
  assert!(maria.output_li().len() == 1);

  let oracle =
    bind::<OracleDialect>(&fixture, ctx("anydb", "alice"), &select(false)).expect("oracle bind");
  assert!(oracle.output_li().len() == 1);
}

#[test]
fn default_null_ordering_follows_dialect() {
  let fixture = Fixture::new();
  let pg =
    bind::<PgDialect>(&fixture, ctx(OFFLINE_DB_NAME, "alice"), &select(true)).expect("pg bind");
  assert_eq!(sort_null_order(&pg), NullOrder::Last);

  let maria =
    bind::<MariaDbDialect>(&fixture, ctx("public", "alice"), &select(true)).expect("mariadb bind");
  assert_eq!(sort_null_order(&maria), NullOrder::First);

  let oracle =
    bind::<OracleDialect>(&fixture, ctx("anydb", "alice"), &select(true)).expect("oracle bind");
  assert_eq!(sort_null_order(&oracle), NullOrder::Last);
}

#[test]
fn splitter_uses_dialect_pushdown_safety() {
  let fixture = Fixture::new();
  // `||` concatenates under PostgreSQL. MariaDB only agrees when
  // `PIPES_AS_CONCAT` is set, so its default-mode `||` is logical `OR`; Oracle
  // additionally treats the empty string as NULL. Both dialects must keep the
  // predicate on the host instead of lowering it to the TiKV Coprocessor.
  for (pushed, split) in [
    (
      true,
      split_filter::<PgDialect>(&fixture, OFFLINE_DB_NAME, "alice"),
    ),
    (
      false,
      split_filter::<MariaDbDialect>(&fixture, "public", "alice"),
    ),
    (
      false,
      split_filter::<OracleDialect>(&fixture, "anydb", "alice"),
    ),
  ] {
    let has_selection = split.has_exec(|exec| matches!(exec, TiKvExec::Selection { .. }));
    let has_local = split.has_local(|local| matches!(local, LocalExec::LocalFilter { .. }));
    assert_eq!(has_selection, pushed);
    assert_eq!(has_local, !pushed);
  }
}

fn split_filter<D: SqlDialect>(fixture: &Fixture, db_name: &str, user: &str) -> PushdownPlan {
  let stmt = IrStmt::Select(Box::new(QueryStmt {
    body: SetExpr::Select(Box::new(SelectCore {
      item_li: vec![SelectItem {
        expr: IrExpr::Column {
          qualifier_li: Vec::new(),
          name: Ident::new("id"),
        },
        alias: None,
      }],
      from_li: vec![FromItem::Table {
        name: ObjectName::simple("t"),
        alias: None,
      }],
      where_clause: Some(Box::new(IrExpr::Binary {
        op: BinaryOp::Eq,
        left: Box::new(IrExpr::Binary {
          op: BinaryOp::Concat,
          left: Box::new(IrExpr::Column {
            qualifier_li: Vec::new(),
            name: Ident::new("name"),
          }),
          right: Box::new(IrExpr::Column {
            qualifier_li: Vec::new(),
            name: Ident::new("name"),
          }),
        }),
        right: Box::new(IrExpr::Column {
          qualifier_li: Vec::new(),
          name: Ident::new("name"),
        }),
      })),
      ..SelectCore::default()
    })),
    ..QueryStmt::default()
  }));
  let plan = bind::<D>(fixture, ctx(db_name, user), &stmt).expect("bind");
  let reference = plan.as_ref();
  TiKvPushdownSplitter::<D>::new(reference, SplitterCtx::default())
    .split(plan.root())
    .expect("split")
}

#[test]
fn join_using_resolves_both_sides_before_merging_scopes() {
  let stmt = IrStmt::Select(Box::new(QueryStmt {
    body: SetExpr::Select(Box::new(SelectCore {
      item_li: vec![SelectItem {
        expr: IrExpr::Column {
          qualifier_li: Vec::new(),
          name: Ident::new("x"),
        },
        alias: None,
      }],
      from_li: vec![FromItem::Join {
        kind: JoinKind::Inner,
        left: Box::new(FromItem::Table {
          name: ObjectName::simple("a"),
          alias: None,
        }),
        right: Box::new(FromItem::Table {
          name: ObjectName::simple("b"),
          alias: None,
        }),
        condition: JoinCondition::Using(vec![Ident::new("x")]),
      }],
      ..SelectCore::default()
    })),
    ..QueryStmt::default()
  }));
  let fixture = Fixture::new();
  let plan = bind::<PgDialect>(&fixture, ctx(OFFLINE_DB_NAME, "alice"), &stmt).expect("bind");
  assert!(plan.node_li.iter().any(|node| matches!(
    node,
    PlanNode::Join(join) if join.on.is_some()
  )));
}

#[test]
fn function_arguments_land_in_the_argument_pool() {
  use anydb_expr::ExprNode;
  use anydb_sql_ir::FuncCall;

  let fixture = Fixture::new();
  let view = fixture.view();
  let stmt = IrStmt::Select(Box::new(QueryStmt {
    body: SetExpr::Select(Box::new(SelectCore {
      item_li: vec![SelectItem {
        expr: IrExpr::FuncCall(Box::new(FuncCall {
          name: ObjectName::simple("lower"),
          arg_li: vec![IrExpr::Column {
            qualifier_li: Vec::new(),
            name: Ident::new("name"),
          }],
          distinct: false,
          filter: None,
          order_by_li: Vec::new(),
          over: None,
        })),
        alias: None,
      }],
      from_li: vec![FromItem::Table {
        name: ObjectName::simple("t"),
        alias: None,
      }],
      ..SelectCore::default()
    })),
    ..QueryStmt::default()
  }));
  let ctx = BindContext::<PgDialect>::new(
    TenantId::new(1),
    DatabaseId::new(1),
    OFFLINE_DB_NAME,
    "alice",
  );
  let plan = IrBinder::<_, PgDialect>::new(&view, ctx, RoleContext::role(RoleId::new(1)))
    .bind(&stmt)
    .expect("bind function call");
  assert!(!plan.expr_arg_li.is_empty());
  let arg_range = plan
    .expr_node_li
    .iter()
    .find_map(|node| match node {
      ExprNode::FuncCall { arg_li, .. } => Some(arg_li.clone()),
      _ => None,
    })
    .expect("function call node");
  let arg = plan.expr_arg_li[arg_range.start as usize];
  assert!(matches!(
    plan.expr_node_li[arg.index()],
    ExprNode::Column(_)
  ));
}

#[test]
fn order_by_a_non_output_column_adds_a_hidden_projection() {
  let fixture = Fixture::new();
  let view = fixture.view();
  let stmt = IrStmt::Select(Box::new(QueryStmt {
    body: SetExpr::Select(Box::new(SelectCore {
      item_li: vec![SelectItem {
        expr: IrExpr::Column {
          qualifier_li: Vec::new(),
          name: Ident::new("name"),
        },
        alias: None,
      }],
      from_li: vec![FromItem::Table {
        name: ObjectName::simple("t"),
        alias: None,
      }],
      ..SelectCore::default()
    })),
    order_by_li: vec![OrderByItem {
      expr: IrExpr::Column {
        qualifier_li: Vec::new(),
        name: Ident::new("id"),
      },
      direction: SortDir::Asc,
      null_order: NullOrder::Default,
    }],
    ..QueryStmt::default()
  }));
  let ctx = BindContext::<PgDialect>::new(
    TenantId::new(1),
    DatabaseId::new(1),
    OFFLINE_DB_NAME,
    "alice",
  );
  let plan = IrBinder::<_, PgDialect>::new(&view, ctx, RoleContext::role(RoleId::new(1)))
    .bind(&stmt)
    .expect("bind order by");
  assert_eq!(plan.output_li().len(), 1);
  // The trim projection above the Sort keeps exactly the visible column.
  let root = plan.node(plan.root()).expect("root");
  assert!(matches!(root, PlanNode::Project { .. }));
}

#[test]
fn non_oracle_pseudocolumn_names_are_ordinary_columns() {
  let fixture = Fixture::new();
  // MariaDB has no `ROWNUM` or `LEVEL` pseudocolumns: user columns with those
  // names must resolve normally instead of being captured by the Oracle binder.
  let stmt = IrStmt::Select(Box::new(QueryStmt {
    body: SetExpr::Select(Box::new(SelectCore {
      item_li: vec![SelectItem {
        expr: IrExpr::Column {
          qualifier_li: Vec::new(),
          name: Ident::new("rownum"),
        },
        alias: None,
      }],
      from_li: vec![FromItem::Table {
        name: ObjectName::simple("rt"),
        alias: None,
      }],
      where_clause: Some(Box::new(IrExpr::Binary {
        op: BinaryOp::Gt,
        left: Box::new(IrExpr::Column {
          qualifier_li: Vec::new(),
          name: Ident::new("level"),
        }),
        right: Box::new(IrExpr::Int(0)),
      })),
      ..SelectCore::default()
    })),
    ..QueryStmt::default()
  }));
  let plan = bind::<MariaDbDialect>(&fixture, ctx("public", "alice"), &stmt).expect("mariadb bind");
  assert_eq!(plan.output_li().len(), 1);
  assert!(
    !plan
      .node_li
      .iter()
      .any(|node| matches!(node, PlanNode::Window(_) | PlanNode::Limit { .. }))
  );
}

#[test]
fn generic_binder_handles_case_in_list_and_group_by() {
  let fixture = Fixture::new();
  let stmt = IrStmt::Select(Box::new(QueryStmt {
    body: SetExpr::Select(Box::new(SelectCore {
      item_li: vec![
        SelectItem {
          expr: IrExpr::Column {
            qualifier_li: Vec::new(),
            name: Ident::new("name"),
          },
          alias: None,
        },
        SelectItem {
          expr: IrExpr::InList {
            expr: Box::new(IrExpr::Column {
              qualifier_li: Vec::new(),
              name: Ident::new("name"),
            }),
            item_li: vec![IrExpr::Text("a".into()), IrExpr::Text("b".into())],
            negated: false,
          },
          alias: Some(Ident::new("matched")),
        },
      ],
      from_li: vec![FromItem::Table {
        name: ObjectName::simple("t"),
        alias: None,
      }],
      group_by_li: vec![IrExpr::Column {
        qualifier_li: Vec::new(),
        name: Ident::new("name"),
      }],
      ..SelectCore::default()
    })),
    ..QueryStmt::default()
  }));
  let plan =
    bind::<MariaDbDialect>(&fixture, ctx("public", "alice"), &stmt).expect("mariadb group");
  assert!(
    plan
      .node_li
      .iter()
      .any(|node| matches!(node, PlanNode::Aggregate(_)))
  );
  assert_eq!(plan.output_li().len(), 2);
}
