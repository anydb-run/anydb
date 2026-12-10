//! PostgreSQL parser -> shared IR -> generic binder chain.

mod support;

use anydb_base::{DatabaseId, RoleId, SchemaId, ScopeId, SqlType, TableId, TenantId};
use anydb_parser::PgParser;
use anydb_plan::{
  BindContext, CatalogSnapshotView, IrBinder, RoleContext, SchemaMeta, SchemaSnapshot,
  SchemaSnapshotContent,
};
use anydb_sql_dialect::PgDialect;
use anydb_sql_ir::{Error, IrStmt, SqlParserSpi};
use hipstr::LocalHipStr;
use support::{SharedTableSpec, shared_table};

fn schema() -> anydb_plan::SchemaSnapshot {
  let schema = SchemaMeta {
    schema_id: SchemaId::new(1),
    db_id: DatabaseId::new(1),
    name: LocalHipStr::from(String::from("public")),
    owner_role_id: RoleId::new(1),
  };
  let table = shared_table(SharedTableSpec {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: "t",
    scope_id: ScopeId::new(1),
    phys_table_id: 1_025,
    col_li: &[("id", SqlType::Int8), ("name", SqlType::Text)],
  });
  SchemaSnapshot::from_parts(SchemaSnapshotContent {
    tenant_id: TenantId::new(1),
    db_li: Vec::new(),
    schema_li: vec![schema],
    table_li: vec![table],
    view_li: Vec::new(),
    sequence_li: Vec::new(),
    default_li: Vec::new(),
    role_member_li: Vec::new(),
  })
}

#[test]
fn parser_output_binds_through_ir_binder() {
  let stmt_li =
    <PgParser as SqlParserSpi>::parse_sql("SELECT id, name FROM t WHERE id > $1 ORDER BY name")
      .expect("parse");
  assert_eq!(stmt_li.len(), 1);
  let snapshot = schema();
  let view = CatalogSnapshotView::new(
    snapshot.db_li(),
    snapshot.schema_li(),
    snapshot.table_li(),
    snapshot.view_li(),
    snapshot.sequence_li(),
  );
  let ctx = BindContext::<PgDialect>::new(TenantId::new(1), DatabaseId::new(1), "anydb", "alice");
  let plan = IrBinder::<_, PgDialect>::new(&view, ctx, RoleContext::role(RoleId::new(1)))
    .bind(&stmt_li[0])
    .expect("bind");
  assert_eq!(plan.output_li().len(), 2);
  assert_eq!(plan.param_li.len(), 1);
}

#[test]
fn unsupported_statement_keeps_an_explicit_diagnostic() {
  let err = <PgParser as SqlParserSpi>::parse_sql("CREATE TABLE t (id int8)")
    .expect_err("DDL is outside the shared subset");
  assert!(matches!(err, Error::Unsupported(_)));
}

#[test]
fn dml_subset_converts_to_ir() {
  let stmt_li = <PgParser as SqlParserSpi>::parse_sql(
    "INSERT INTO t (id, name) VALUES (1, 'a');\
     UPDATE t SET name = 'b' WHERE id = 1;\
     DELETE FROM t WHERE id > 2",
  )
  .expect("parse");
  assert_eq!(stmt_li.len(), 3);
  assert!(matches!(stmt_li[0], IrStmt::Insert(_)));
  assert!(matches!(stmt_li[1], IrStmt::Update(_)));
  assert!(matches!(stmt_li[2], IrStmt::Delete(_)));

  let snapshot = schema();
  let view = CatalogSnapshotView::new(
    snapshot.db_li(),
    snapshot.schema_li(),
    snapshot.table_li(),
    snapshot.view_li(),
    snapshot.sequence_li(),
  );
  for stmt in &stmt_li {
    let ctx = BindContext::<PgDialect>::new(TenantId::new(1), DatabaseId::new(1), "anydb", "alice");
    IrBinder::<_, PgDialect>::new(&view, ctx, RoleContext::role(RoleId::new(1)))
      .bind(stmt)
      .expect("bind DML");
  }
}

#[test]
fn returning_columns_lower_into_the_plan() {
  let stmt_li =
    <PgParser as SqlParserSpi>::parse_sql("INSERT INTO t (id, name) VALUES (1, 'a') RETURNING id")
      .expect("parse");
  let snapshot = schema();
  let view = CatalogSnapshotView::new(
    snapshot.db_li(),
    snapshot.schema_li(),
    snapshot.table_li(),
    snapshot.view_li(),
    snapshot.sequence_li(),
  );
  let ctx = BindContext::<PgDialect>::new(TenantId::new(1), DatabaseId::new(1), "anydb", "alice");
  let plan = IrBinder::<_, PgDialect>::new(&view, ctx, RoleContext::role(RoleId::new(1)))
    .bind(&stmt_li[0])
    .expect("bind");
  assert_eq!(plan.output_li().len(), 1);
  assert!(!plan.project_item_li.is_empty());
}
