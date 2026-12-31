//! Multi-database clamps and catalog row alignment.

use core::num::NonZeroU32;

use anydb_base::{ColId, DatabaseId, OidMap, OrgId, OwnedDatum, RoleId, SchemaId, TableId};
use anydb_catalog::{ColumnMeta, ConstraintKind, ConstraintMeta};
use anydb_pg_sysview::{
  Error, INT4_ARRAY, Lookup, SnapshotSource, SysFuncEval, TableUsage, UsageSnapshot,
  VirtualSysTableScan, proc_by_name, proc_by_oid, relation, schema_pg_oid, type_by_name,
};
use anydb_plan::SchemaMeta;
use anydb_spi_type::SqlType;

#[path = "common/role_fixture.rs"]
mod role_fixture;
#[path = "common/scope_base.rs"]
mod scope_base;

use role_fixture::role;
use scope_base::{
  DatumExt, column, db_meta, hip, multi_db_source, org_admin_ctx, row_li_for, schema_meta,
  table_meta,
};

fn constraint(name: &str, kind: ConstraintKind, col_li: Vec<ColId>) -> ConstraintMeta {
  ConstraintMeta {
    name: hip(name),
    pg_oid: NonZeroU32::MIN,
    kind,
    conenforced: true,
    conperiod: false,
    convalidated: true,
    col_li,
    expr_raw: Some(Vec::from(&b"id > 0"[..])),
  }
}

#[test]
fn org_admin_enumerates_every_visible_database() {
  let source = multi_db_source();
  let ctx = org_admin_ctx();
  let view_li = row_li_for("pg_catalog", "pg_views", &source, &ctx);
  assert_eq!(view_li.len(), 2);
  let name = column("pg_catalog", "pg_views", "viewname");
  assert_eq!(view_li[0][name].as_text(), Some("v_alpha"));
  assert_eq!(view_li[1][name].as_text(), Some("v_beta"));
}

#[test]
fn information_schema_is_clamped_to_the_session_database() {
  let source = multi_db_source();
  let ctx = org_admin_ctx();
  let table_li = row_li_for("information_schema", "tables", &source, &ctx);
  assert_eq!(
    table_li.len(),
    2,
    "base table and view of the session database"
  );
  let name_li: Vec<&str> = table_li
    .iter()
    .filter_map(|row| row[column("information_schema", "tables", "table_name")].as_text())
    .collect();
  assert!(name_li.contains(&"orders"));
  assert!(name_li.contains(&"v_alpha"));
  assert!(!name_li.contains(&"v_beta"));
}

#[test]
fn check_and_key_column_usage_skip_non_matching_constraint() {
  let table = table_meta(
    1,
    9,
    "t",
    vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    vec![
      constraint("t_unique", ConstraintKind::Unique, Vec::new()),
      constraint("t_check", ConstraintKind::Check, Vec::new()),
    ],
  );
  let source = SnapshotSource::new(
    OrgId::new(1),
    vec![db_meta(1, "alpha", 7)],
    vec![schema_meta(1, 1)],
    vec![table],
    Vec::new(),
    Vec::new(),
  );
  let ctx = org_admin_ctx();
  let check_li = row_li_for("information_schema", "check_constraints", &source, &ctx);
  assert_eq!(
    check_li.len(),
    1,
    "the later check constraint must be reached"
  );
  let name = column("information_schema", "check_constraints", "constraint_name");
  assert_eq!(check_li[0][name].as_text(), Some("t_check"));

  let table = table_meta(
    1,
    10,
    "u",
    vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    vec![
      constraint("u_unique", ConstraintKind::Unique, Vec::new()),
      constraint("u_pkey", ConstraintKind::PrimaryKey, vec![ColId::new(1)]),
    ],
  );
  let source = SnapshotSource::new(
    OrgId::new(1),
    vec![db_meta(1, "alpha", 7)],
    vec![schema_meta(1, 1)],
    vec![table],
    Vec::new(),
    Vec::new(),
  );
  let ctx = org_admin_ctx();
  let usage_li = row_li_for("information_schema", "key_column_usage", &source, &ctx);
  assert_eq!(
    usage_li.len(),
    1,
    "the later key constraint must be reached"
  );
}

#[test]
fn pg_class_user_relation_is_not_shared() {
  let table = table_meta(
    1,
    11,
    "t",
    vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    Vec::new(),
  );
  let source = SnapshotSource::new(
    OrgId::new(1),
    vec![db_meta(1, "alpha", 7)],
    vec![schema_meta(1, 1)],
    vec![table],
    Vec::new(),
    Vec::new(),
  );
  let ctx = org_admin_ctx();
  let row_li = row_li_for("pg_catalog", "pg_class", &source, &ctx);
  let shared = column("pg_catalog", "pg_class", "relisshared");
  assert_eq!(row_li[0][shared], OwnedDatum::Bool(false));
}

#[test]
fn attribute_and_attrdef_row_align_attnum_and_adbin() {
  let mut name_col = ColumnMeta::new(ColId::new(1), "name", SqlType::Text);
  name_col.default_val = Some(OwnedDatum::Int4(1));
  let table = table_meta(1, 12, "t", vec![name_col], Vec::new());
  let source = SnapshotSource::new(
    OrgId::new(1),
    vec![db_meta(1, "alpha", 7)],
    vec![schema_meta(1, 1)],
    vec![table],
    Vec::new(),
    Vec::new(),
  );
  let ctx = org_admin_ctx();
  let attr = row_li_for("pg_catalog", "pg_attribute", &source, &ctx);
  assert_eq!(
    attr[0][column("pg_catalog", "pg_attribute", "attlen")],
    OwnedDatum::Int2(-1)
  );
  assert_eq!(
    attr[0][column("pg_catalog", "pg_attribute", "attnum")],
    OwnedDatum::Int2(1)
  );

  let attrdef = row_li_for("pg_catalog", "pg_attrdef", &source, &ctx);
  assert_eq!(attrdef.len(), 1);
  let adbin = column("pg_catalog", "pg_attrdef", "adbin");
  assert!(!attrdef[0][adbin].is_null());
}

#[test]
fn information_schema_columns_dtd_identifier_is_one_based() {
  let table = table_meta(
    1,
    13,
    "t",
    vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "name", SqlType::Text),
    ],
    Vec::new(),
  );
  let source = SnapshotSource::new(
    OrgId::new(1),
    vec![db_meta(1, "alpha", 7)],
    vec![schema_meta(1, 1)],
    vec![table],
    Vec::new(),
    Vec::new(),
  );
  let ctx = org_admin_ctx();
  let row_li = row_li_for("information_schema", "columns", &source, &ctx);
  let dtd = column("information_schema", "columns", "dtd_identifier");
  assert_eq!(row_li[0][dtd].as_text(), Some("1"));
  assert_eq!(row_li[1][dtd].as_text(), Some("2"));
}

#[test]
fn database_row_uses_catalog_owner() {
  let source = multi_db_source().with_role_li(vec![role(7, 7, "owner7"), role(8, 8, "owner8")]);
  let ctx = org_admin_ctx();
  let row_li = row_li_for("pg_catalog", "pg_database", &source, &ctx);
  let datdba = column("pg_catalog", "pg_database", "datdba");
  assert_eq!(row_li[0][datdba], OwnedDatum::Oid(7));
  assert_eq!(row_li[1][datdba], OwnedDatum::Oid(8));
}

#[test]
fn dictionary_lookup_cover_set_returning_function() {
  assert!(proc_by_name("pg_relation_filenode").is_some());
  assert!(proc_by_name("pg_get_serial_sequence").is_some());
  assert!(proc_by_name("pg_get_statisticsobjdef").is_some());
  assert!(proc_by_name("pg_indexes_size").is_some());
  for name in ["bool", "text", "vector", "_int4", "_regcollation"] {
    assert_eq!(
      type_by_name(name).map(|row| row.name),
      Some(name),
      "type map index for {name}"
    );
  }
  // Array-returning functions are not set-returning in PostgreSQL.
  let row = proc_by_oid(11_059).expect("pg_blocking_pids");
  assert!(!row.retset());
  assert_eq!(row.rettype, INT4_ARRAY);
  let row = proc_by_oid(11_004).expect("current_schemas");
  assert!(!row.retset());
}

#[test]
fn pg_constraint_convalidated_and_conenforced_are_independent() {
  let mut check = constraint("t_check", ConstraintKind::Check, Vec::new());
  check.conenforced = false;
  let table = table_meta(
    1,
    14,
    "t",
    vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    vec![check],
  );
  let source = SnapshotSource::new(
    OrgId::new(1),
    vec![db_meta(1, "alpha", 7)],
    vec![schema_meta(1, 1)],
    vec![table],
    Vec::new(),
    Vec::new(),
  );
  let ctx = org_admin_ctx();
  let row_li = row_li_for("pg_catalog", "pg_constraint", &source, &ctx);
  assert_eq!(
    row_li[0][column("pg_catalog", "pg_constraint", "convalidated")],
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    row_li[0][column("pg_catalog", "pg_constraint", "conenforced")],
    OwnedDatum::Bool(false)
  );
}

#[test]
fn pg_proc_exposes_set_returning_and_array_return_type() {
  let source = multi_db_source();
  let ctx = org_admin_ctx();
  let spec = relation("pg_proc").expect("pg_proc");

  // `pg_blocking_pids` returns `int4[]` but is not set-returning.
  let row_li = VirtualSysTableScan::new(spec, &source, &ctx, Lookup::by_oid(11_059)).collect();
  assert_eq!(row_li.len(), 1);
  let row = &row_li[0];
  assert_eq!(
    row[column("pg_catalog", "pg_proc", "proretset")],
    OwnedDatum::Bool(false)
  );
  assert_eq!(
    row[column("pg_catalog", "pg_proc", "prorettype")],
    OwnedDatum::Oid(1_007)
  );

  // A genuine set-returning function still reports `proretset = true`.
  let row_li = VirtualSysTableScan::new(spec, &source, &ctx, Lookup::by_oid(11_067)).collect();
  assert_eq!(row_li.len(), 1);
  assert_eq!(
    row_li[0][column("pg_catalog", "pg_proc", "proretset")],
    OwnedDatum::Bool(true)
  );
}

#[test]
fn newly_wired_catalog_functions_and_strict_null_checks() {
  let org = OrgId::new(1);
  let db = DatabaseId::new(1);
  let mut ctx = org_admin_ctx();
  ctx.usage = UsageSnapshot {
    table_li: vec![TableUsage {
      org_id: org,
      db_id: db,
      table_id: TableId::new(1),
      storage_byte: 4_096,
      index_byte: 2_048,
    }],
    ..UsageSnapshot::default()
  };

  let temp_schema = SchemaMeta {
    schema_id: SchemaId::new(9),
    db_id: db,
    name: hip("pg_temp_4242"),
    owner_role_id: RoleId::new(10),
  };
  let orders = table_meta(
    1,
    1,
    "orders",
    vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    Vec::new(),
  );
  let orders_oid = orders.meta.pg_oid;
  let source = SnapshotSource::new(
    org,
    vec![db_meta(1, "alpha", 7)],
    vec![schema_meta(1, 1), temp_schema],
    vec![orders],
    Vec::new(),
    Vec::new(),
  )
  .with_role_li(vec![role(10, 7_010, "alice")]);

  let mut eval = SysFuncEval::new(&ctx, &source);
  let text = |s: &str| OwnedDatum::Text(s.into());

  // `pg_relation_filenode`
  assert_eq!(
    eval
      .eval("pg_relation_filenode", &[text("public.orders")])
      .expect("filenode by name"),
    OwnedDatum::Oid(orders_oid)
  );
  assert_eq!(
    eval
      .eval("pg_relation_filenode", &[OwnedDatum::Oid(orders_oid)])
      .expect("filenode by oid"),
    OwnedDatum::Oid(orders_oid)
  );
  assert_eq!(
    eval
      .eval("pg_relation_filenode", &[text("pg_catalog.pg_class")])
      .expect("filenode pg_class"),
    OwnedDatum::Oid(1_259)
  );
  assert_eq!(
    eval
      .eval("pg_relation_filenode", &[OwnedDatum::Int4(0)])
      .expect("filenode 0"),
    OwnedDatum::Null
  );
  assert_eq!(
    eval
      .eval("pg_relation_filenode", &[OwnedDatum::Int4(999_999)])
      .expect("filenode missing oid"),
    OwnedDatum::Null
  );
  assert!(matches!(
    eval.eval("pg_relation_filenode", &[text("no_such_relation")]),
    Err(Error::UnknownRelation(_))
  ));

  // `pg_get_statisticsobjdef`
  assert_eq!(
    eval
      .eval("pg_get_statisticsobjdef", &[OwnedDatum::Int4(0)])
      .expect("statisticsobjdef 0"),
    OwnedDatum::Null
  );
  assert_eq!(
    eval
      .eval("pg_get_statisticsobjdef", &[OwnedDatum::Oid(12_345)])
      .expect("statisticsobjdef missing"),
    OwnedDatum::Null
  );

  // `pg_indexes_size`
  assert_eq!(
    eval
      .eval("pg_indexes_size", &[text("public.orders")])
      .expect("indexes size by name"),
    OwnedDatum::Int8(2_048)
  );
  assert_eq!(
    eval
      .eval("pg_indexes_size", &[OwnedDatum::Oid(orders_oid)])
      .expect("indexes size by oid"),
    OwnedDatum::Int8(2_048)
  );
  assert!(matches!(
    eval.eval("pg_indexes_size", &[text("no_such_relation")]),
    Err(Error::UnknownRelation(_))
  ));

  // `to_reg*` family
  assert_eq!(
    eval
      .eval("to_regtype", &[text("integer")])
      .expect("to_regtype"),
    OwnedDatum::Oid(OidMap::INT4)
  );
  assert_eq!(
    eval
      .eval(
        "to_regtype",
        &[OwnedDatum::Int4(i32::try_from(OidMap::INT4).unwrap_or(23))]
      )
      .expect("to_regtype numeric"),
    OwnedDatum::Oid(OidMap::INT4)
  );
  assert_eq!(
    eval
      .eval("to_regtype", &[text("no_such_type")])
      .expect("to_regtype missing"),
    OwnedDatum::Null
  );
  assert_eq!(
    eval
      .eval("to_regtype", &[OwnedDatum::Null])
      .expect("to_regtype null"),
    OwnedDatum::Null
  );

  assert_eq!(
    eval
      .eval("to_regproc", &[text("version")])
      .expect("to_regproc"),
    OwnedDatum::Oid(11_001)
  );
  assert_eq!(
    eval
      .eval("to_regproc", &[OwnedDatum::Int4(11_001)])
      .expect("to_regproc numeric"),
    OwnedDatum::Oid(11_001)
  );
  assert_eq!(
    eval
      .eval("to_regproc", &[text("no_such_proc")])
      .expect("to_regproc missing"),
    OwnedDatum::Null
  );

  assert_eq!(
    eval
      .eval("to_regprocedure", &[text("current_setting(text, bool)")])
      .expect("to_regprocedure"),
    OwnedDatum::Oid(11_015)
  );
  assert_eq!(
    eval
      .eval("to_regprocedure", &[OwnedDatum::Int4(11_015)])
      .expect("to_regprocedure numeric"),
    OwnedDatum::Oid(11_015)
  );
  assert_eq!(
    eval
      .eval("to_regprocedure", &[text("current_setting(int4)")])
      .expect("to_regprocedure missing"),
    OwnedDatum::Null
  );
  assert_eq!(
    eval
      .render_reg_name(SqlType::Regprocedure, 11_015)
      .expect("render_reg_name regprocedure"),
    "current_setting(text,boolean)"
  );
  assert_eq!(
    eval
      .render_reg_name(SqlType::Regprocedure, 0)
      .expect("render_reg_name regprocedure 0"),
    "-"
  );

  assert_eq!(
    eval
      .eval("to_regrole", &[text("alice")])
      .expect("to_regrole"),
    OwnedDatum::Oid(7_010)
  );
  assert_eq!(
    eval
      .eval("to_regrole", &[OwnedDatum::Int4(7_010)])
      .expect("to_regrole numeric"),
    OwnedDatum::Oid(7_010)
  );
  assert_eq!(
    eval
      .eval("to_regrole", &[text("no_such_role")])
      .expect("to_regrole missing"),
    OwnedDatum::Null
  );

  assert_eq!(
    eval
      .eval("to_regnamespace", &[text("pg_catalog")])
      .expect("to_regnamespace"),
    OwnedDatum::Oid(11)
  );
  assert_eq!(
    eval
      .eval("to_regnamespace", &[OwnedDatum::Int4(11)])
      .expect("to_regnamespace numeric"),
    OwnedDatum::Oid(11)
  );
  assert_eq!(
    eval
      .eval("to_regnamespace", &[text("no_such_schema")])
      .expect("to_regnamespace missing"),
    OwnedDatum::Null
  );

  for (name, expected_oid) in [
    ("to_regtype", 11_099_u32),
    ("to_regproc", 11_100),
    ("to_regprocedure", 11_101),
    ("to_regrole", 11_102),
    ("to_regnamespace", 11_103),
    ("pg_my_temp_schema", 11_104),
  ] {
    assert_eq!(proc_by_name(name).map(|row| row.oid), Some(expected_oid));
  }

  // `pg_my_temp_schema`
  assert_eq!(
    eval.eval("pg_my_temp_schema", &[]).expect("my temp schema"),
    OwnedDatum::Oid(schema_pg_oid(SchemaId::new(9)))
  );
  let empty_temp_source = SnapshotSource::new(
    org,
    vec![db_meta(1, "alpha", 7)],
    vec![schema_meta(1, 1)],
    Vec::new(),
    Vec::new(),
    Vec::new(),
  );
  let mut empty_temp_eval = SysFuncEval::new(&ctx, &empty_temp_source);
  assert_eq!(
    empty_temp_eval
      .eval("pg_my_temp_schema", &[])
      .expect("no temp schema"),
    OwnedDatum::Oid(0)
  );

  // `STRICT` NULL checks on multi-argument and newly wired functions
  for (func, args) in [
    ("format_type", vec![OwnedDatum::Int4(23), OwnedDatum::Null]),
    ("pg_get_expr", vec![text("a + 1"), OwnedDatum::Null]),
    (
      "pg_get_expr",
      vec![text("a + 1"), OwnedDatum::Oid(orders_oid), OwnedDatum::Null],
    ),
    (
      "pg_get_indexdef",
      vec![
        OwnedDatum::Oid(1),
        OwnedDatum::Null,
        OwnedDatum::Bool(false),
      ],
    ),
    (
      "pg_get_constraintdef",
      vec![OwnedDatum::Oid(1), OwnedDatum::Null],
    ),
    (
      "pg_get_triggerdef",
      vec![OwnedDatum::Oid(1), OwnedDatum::Null],
    ),
    ("pg_get_ruledef", vec![OwnedDatum::Oid(1), OwnedDatum::Null]),
    ("pg_get_viewdef", vec![OwnedDatum::Oid(1), OwnedDatum::Null]),
    (
      "pg_relation_size",
      vec![text("public.orders"), OwnedDatum::Null],
    ),
    ("pg_table_size", vec![OwnedDatum::Null]),
    ("pg_total_relation_size", vec![OwnedDatum::Null]),
    ("pg_relation_filenode", vec![OwnedDatum::Null]),
    ("pg_get_statisticsobjdef", vec![OwnedDatum::Null]),
    ("pg_indexes_size", vec![OwnedDatum::Null]),
  ] {
    assert_eq!(
      eval.eval(func, &args).expect(func),
      OwnedDatum::Null,
      "{func}({args:?})"
    );
  }
}
