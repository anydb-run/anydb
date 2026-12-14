//! r4d1a: scope resolution case rules and qualified-name validation.
//!
//! A table alias follows the dialect's table case rule while a column name
//! follows the column rule, so a MariaDB `T.a` and a `T.*` expansion agree on
//! the same alias spelling. Database and schema qualifiers in front of the
//! alias are validated level by level.

mod support;

use anydb_base::{DatabaseId, RoleId, SchemaId, ScopeId, SqlType, TableId, TenantId};
use anydb_plan::{
  BindContext, CatalogSnapshotView, Error, IrBinder, OFFLINE_DB_ID, OFFLINE_DB_NAME,
  OFFLINE_TENANT_ID, PlanIr, RoleContext, SchemaMeta, TableSnapshot,
};
use anydb_sql_dialect::{MariaDbDialect, PgDialect};
use anydb_sql_ir::{
  FromItem, Ident, IrExpr, IrStmt, ObjectName, QueryStmt, SelectCore, SelectItem, SetExpr,
};
use hipstr::LocalHipStr;
use support::{SharedTableSpec, shared_table};

/// One schema and one two-column table `t(a, b)`.
struct Fixture {
  schema_li: Vec<SchemaMeta>,
  table_li: Vec<TableSnapshot>,
}

impl Fixture {
  fn new() -> Self {
    Self {
      schema_li: vec![SchemaMeta {
        schema_id: SchemaId::new(1),
        db_id: OFFLINE_DB_ID,
        name: LocalHipStr::from("public"),
        owner_role_id: RoleId::new(1),
      }],
      table_li: vec![shared_table(SharedTableSpec {
        tenant_id: OFFLINE_TENANT_ID,
        db_id: OFFLINE_DB_ID,
        schema_id: SchemaId::new(1),
        table_id: TableId::new(1),
        name: "t",
        scope_id: ScopeId::new(7),
        phys_table_id: 1_024,
        col_li: &[("a", SqlType::Int8), ("b", SqlType::Int8)],
      })],
    }
  }

  fn view(&self) -> CatalogSnapshotView<'_> {
    CatalogSnapshotView::new(&[], &self.schema_li, &self.table_li, &[], &[])
  }
}

fn qualified_col(qualifier_li: &[anydb_sql_ir::Ident], name: &str) -> IrExpr {
  IrExpr::Column {
    qualifier_li: qualifier_li.to_vec(),
    name: Ident::new(name),
  }
}

fn qualified_star(qualifier: &anydb_sql_ir::Ident) -> IrExpr {
  IrExpr::QualifiedStar {
    qualifier_li: vec![qualifier.clone()],
  }
}

/// `SELECT <expr> FROM t AS <alias>`.
fn select_item(expr: IrExpr, alias: Ident) -> IrStmt {
  IrStmt::Select(Box::new(QueryStmt {
    body: SetExpr::Select(Box::new(SelectCore {
      item_li: vec![SelectItem { expr, alias: None }],
      from_li: vec![FromItem::Table {
        name: ObjectName::simple("t"),
        alias: Some(alias),
      }],
      ..SelectCore::default()
    })),
    ..QueryStmt::default()
  }))
}

fn bind<D: anydb_sql_dialect::SqlDialect>(
  fixture: &Fixture,
  db_name: &str,
  item: IrExpr,
  alias: Ident,
) -> Result<PlanIr, Error> {
  let catalog = fixture.view();
  let ctx = BindContext::<D>::new(TenantId::new(1), DatabaseId::new(1), db_name, "alice");
  IrBinder::<_, D>::new(&catalog, ctx, RoleContext::role(RoleId::new(1)))
    .bind(&select_item(item, alias))
}

fn bind_maria(fixture: &Fixture, item: IrExpr, alias: Ident) -> Result<PlanIr, Error> {
  bind::<MariaDbDialect>(fixture, "public", item, alias)
}

fn bind_pg(fixture: &Fixture, item: IrExpr, alias: Ident) -> Result<PlanIr, Error> {
  bind::<PgDialect>(fixture, OFFLINE_DB_NAME, item, alias)
}

#[test]
fn qualified_column_and_star_agree_on_alias_case() {
  let fixture = Fixture::new();
  // MariaDB preserves unquoted identifier case and treats aliases like table
  // names, so both reference forms must accept `T` and reject `t`.
  let exact = bind_maria(
    &fixture,
    qualified_col(&[Ident::new("T")], "a"),
    Ident::new("T"),
  )
  .expect("exact-case alias");
  assert_eq!(exact.output_li().len(), 1);
  let star = bind_maria(&fixture, qualified_star(&Ident::new("T")), Ident::new("T"))
    .expect("exact-case star");
  assert_eq!(star.output_li().len(), 2);
  let wrong_case = bind_maria(
    &fixture,
    qualified_col(&[Ident::new("t")], "a"),
    Ident::new("T"),
  )
  .expect_err("wrong-case alias");
  assert!(matches!(wrong_case, Error::UndefinedColumn { .. }));
  let wrong_case_star = bind_maria(&fixture, qualified_star(&Ident::new("t")), Ident::new("T"))
    .expect_err("wrong-case star");
  assert!(matches!(wrong_case_star, Error::MissingFromEntry { .. }));
  // Unqualified lookup keeps the column case rule and stays case-insensitive.
  let bare = bind_maria(&fixture, qualified_col(&[], "A"), Ident::new("T"))
    .expect("case-insensitive column");
  assert_eq!(bare.output_li().len(), 1);
}

#[test]
fn pg_alias_resolution_stays_exact() {
  let fixture = Fixture::new();
  // PostgreSQL folds unquoted identifiers, so the exact-case pairing is
  // exercised with quoted spellings on both the alias and the qualifier.
  let exact = bind_pg(
    &fixture,
    qualified_col(&[Ident::quoted("T")], "a"),
    Ident::quoted("T"),
  )
  .expect("exact-case alias");
  assert_eq!(exact.output_li().len(), 1);
  let wrong_case = bind_pg(
    &fixture,
    qualified_col(&[Ident::quoted("t")], "a"),
    Ident::quoted("T"),
  )
  .expect_err("wrong-case alias");
  assert!(matches!(wrong_case, Error::UndefinedColumn { .. }));
}

#[test]
fn two_level_database_qualifier_is_validated() {
  let fixture = Fixture::new();
  // `public.T.a` names the current database, so it binds; an unknown database
  // is rejected instead of being silently treated as an alias.
  let current = bind_maria(
    &fixture,
    qualified_col(&[Ident::new("public"), Ident::new("T")], "a"),
    Ident::new("T"),
  )
  .expect("current database");
  assert_eq!(current.output_li().len(), 1);
  let missing = bind_maria(
    &fixture,
    qualified_col(&[Ident::new("otherdb"), Ident::new("T")], "a"),
    Ident::new("T"),
  )
  .expect_err("unknown database");
  assert!(matches!(missing, Error::CrossDatabase { .. }));
}

#[test]
fn three_level_schema_qualifier_is_validated() {
  let fixture = Fixture::new();
  let current = bind_pg(
    &fixture,
    qualified_col(&[Ident::new("public"), Ident::new("t")], "a"),
    Ident::new("T"),
  )
  .expect("existing schema");
  assert_eq!(current.output_li().len(), 1);
  let missing = bind_pg(
    &fixture,
    qualified_col(&[Ident::new("noschema"), Ident::new("t")], "a"),
    Ident::new("T"),
  )
  .expect_err("unknown schema");
  assert!(matches!(missing, Error::UndefinedSchema { .. }));
  let full = bind_pg(
    &fixture,
    qualified_col(
      &[
        Ident::new(OFFLINE_DB_NAME),
        Ident::new("public"),
        Ident::new("t"),
      ],
      "a",
    ),
    Ident::new("T"),
  )
  .expect("database and schema qualifier");
  assert_eq!(full.output_li().len(), 1);
  let wrong_db = bind_pg(
    &fixture,
    qualified_col(
      &[Ident::new("otherdb"), Ident::new("public"), Ident::new("t")],
      "a",
    ),
    Ident::new("T"),
  )
  .expect_err("unknown database qualifier");
  assert!(matches!(wrong_db, Error::CrossDatabase { .. }));
}
