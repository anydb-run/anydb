//! Regression coverage for `pg_table_is_visible`, `pg_type_is_visible` and
//! `pg_function_is_visible` PostgreSQL `namespace.c` parity.

use anydb_base::{DatabaseId, OidMap, OrgId, OwnedDatum, RoleId, SchemaId};
use anydb_pg_binder::SchemaSnapshotExt;
use anydb_pg_sysview::{
  MetaSource, RoutineMeta, SessionAuth, SnapshotSource, SysContext, SysFuncEval, relation_in,
  schema_pg_oid,
};
use anydb_plan::SchemaSnapshot;

const DDL: &str = "
  CREATE SCHEMA hidden;
  CREATE SCHEMA alice;
  CREATE TYPE public.mood AS ENUM ('happy', 'sad');
  CREATE TYPE public.int4 AS ENUM ('custom');
  CREATE TYPE hidden.status AS ENUM ('open', 'closed');
  CREATE TABLE public.orders (id bigint PRIMARY KEY, name text);
  CREATE TABLE public.\"PG_CLASS\" (id bigint NOT NULL);
  CREATE TABLE public.pg_class (id bigint NOT NULL);
  CREATE TABLE hidden.orders (id bigint NOT NULL);
  CREATE TABLE hidden.items (id bigint NOT NULL);
  CREATE TABLE alice.user_tbl (id bigint NOT NULL);
  CREATE VIEW public.order_view AS SELECT id FROM public.orders;
  CREATE SEQUENCE public.order_seq;
  CREATE INDEX orders_name_idx ON public.orders (name);
";

fn routine(
  oid: u32,
  name: &str,
  namespace_oid: u32,
  arg_ty_li: Vec<u32>,
  rettype: u32,
) -> RoutineMeta {
  RoutineMeta {
    oid,
    name: String::from(name),
    namespace_oid,
    arg_ty_li,
    all_arg_ty_li: Vec::new(),
    arg_mode_li: Vec::new(),
    arg_name_li: Vec::new(),
    arg_default_li: Vec::new(),
    narg_defaults: 0,
    config_li: Vec::new(),
    rettype,
    kind: 'f',
    retset: false,
    volatile: 'i',
    strict: true,
    secdef: false,
    lang: 14,
    src: String::from("SELECT $1"),
    execute_grantee_li: Vec::new(),
  }
}

fn setup() -> (SnapshotSource, SysContext) {
  let snapshot = SchemaSnapshot::from_ddl(DDL).expect("snapshot");
  let org = OrgId::new(1);
  let db = DatabaseId::new(1);
  let base_source = SnapshotSource::from_snapshot(&snapshot);
  let hidden_schema = find_schema_id(&base_source, org, db, "hidden");
  let hidden_ns_oid = schema_pg_oid(hidden_schema);
  let source = base_source.with_routine_li(vec![
    routine(
      99_001,
      "calc_total",
      2_200,
      vec![OidMap::INT4],
      OidMap::INT4,
    ),
    routine(
      99_002,
      "calc_total",
      hidden_ns_oid,
      vec![OidMap::INT4],
      OidMap::INT4,
    ),
    routine(
      99_003,
      "hidden_only",
      hidden_ns_oid,
      vec![OidMap::TEXT],
      OidMap::TEXT,
    ),
    routine(
      99_004,
      "calc_total",
      2_200,
      vec![OidMap::TEXT],
      OidMap::TEXT,
    ),
    routine(99_005, "version", 2_200, Vec::new(), OidMap::TEXT),
  ]);
  let session = SessionAuth::database_scoped(org, db, RoleId::new(10), "anydb", "org_a", "alice");
  (source, SysContext::new(session, 1_700_000_000, 4242))
}

fn find_schema_id(source: &SnapshotSource, org: OrgId, db: DatabaseId, name: &str) -> SchemaId {
  let mut index = 0;
  while let Some(schema) = source.schema_at(org, db, index) {
    if schema.name.as_str() == name {
      return schema.schema_id;
    }
    index += 1;
  }
  panic!("missing schema {name}");
}

fn find_table_oid(
  source: &SnapshotSource,
  org: OrgId,
  db: DatabaseId,
  schema_id: SchemaId,
  name: &str,
) -> u32 {
  source
    .table_by_name(org, db, schema_id, name)
    .expect("table")
    .meta
    .pg_oid
}

fn find_enum_oid(
  source: &SnapshotSource,
  org: OrgId,
  db: DatabaseId,
  schema_id: SchemaId,
  name: &str,
) -> (u32, u32) {
  let item = source.enum_by_name(org, db, schema_id, name).expect("enum");
  (item.pg_oid, item.array_oid)
}

fn oid(value: u32) -> OwnedDatum {
  OwnedDatum::Oid(value)
}

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

fn current_schemas_text(
  eval: &mut SysFuncEval<'_, SnapshotSource>,
  include_implicit: bool,
) -> String {
  let OwnedDatum::Array(array) = eval
    .eval("current_schemas", &[OwnedDatum::Bool(include_implicit)])
    .expect("current_schemas")
  else {
    panic!("current_schemas must return an array");
  };
  array.to_string()
}

#[test]
fn is_visible_null_and_missing_oid_return_null() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);

  for func in [
    "pg_table_is_visible",
    "pg_type_is_visible",
    "pg_function_is_visible",
  ] {
    assert_eq!(
      eval.eval(func, &[OwnedDatum::Null]).expect(func),
      OwnedDatum::Null,
      "{func}(NULL)"
    );
    assert_eq!(
      eval.eval(func, &[oid(999_999)]).expect(func),
      OwnedDatum::Null,
      "{func}(999999)"
    );
    assert_eq!(
      eval.eval(func, &[oid(0)]).expect(func),
      OwnedDatum::Null,
      "{func}(0)"
    );
  }
}

#[test]
fn is_visible_accepts_valid_builtin_and_public_oids() {
  let (source, ctx) = setup();
  let org = OrgId::new(1);
  let db = DatabaseId::new(1);
  let public_id = find_schema_id(&source, org, db, "public");
  let orders_oid = find_table_oid(&source, org, db, public_id, "orders");
  let upper_pg_class_oid = find_table_oid(&source, org, db, public_id, "PG_CLASS");
  let orders_idx_oid = source
    .table_by_oid(org, db, orders_oid)
    .expect("orders")
    .meta
    .index_li
    .first()
    .expect("index")
    .pg_oid;
  let view_oid = source.view_at(org, db, 0).expect("view").view_id;
  let seq_oid = source.sequence_at(org, db, 0).expect("seq").pg_oid.get();
  let (mood_oid, mood_array_oid) = find_enum_oid(&source, org, db, public_id, "mood");

  let mut eval = SysFuncEval::new(&ctx, &source);

  // pg_table_is_visible on pg_catalog and public relations, including quoted "PG_CLASS".
  assert_eq!(
    eval
      .eval("pg_table_is_visible", &[oid(1_259)])
      .expect("pg_class"),
    OwnedDatum::Bool(true)
  );
  for rel_oid in [
    orders_oid,
    upper_pg_class_oid,
    orders_idx_oid,
    view_oid,
    seq_oid,
  ] {
    assert_eq!(
      eval
        .eval("pg_table_is_visible", &[oid(rel_oid)])
        .expect("public relation"),
      OwnedDatum::Bool(true)
    );
  }

  // pg_type_is_visible on built-in, user enum/array, and composite row types.
  for type_oid in [
    OidMap::INT4,
    mood_oid,
    mood_array_oid,
    orders_oid ^ 0x8000_0000,
    view_oid ^ 0x8000_0000,
  ] {
    assert_eq!(
      eval
        .eval("pg_type_is_visible", &[oid(type_oid)])
        .expect("visible type"),
      OwnedDatum::Bool(true)
    );
  }

  // pg_function_is_visible on built-in and public routines.
  for proc_oid in [11_001, 99_001, 99_004] {
    assert_eq!(
      eval
        .eval("pg_function_is_visible", &[oid(proc_oid)])
        .expect("visible proc"),
      OwnedDatum::Bool(true)
    );
  }
}

#[test]
fn is_visible_respects_search_path_and_shadowing() {
  let (source, ctx) = setup();
  let org = OrgId::new(1);
  let db = DatabaseId::new(1);
  let public_id = find_schema_id(&source, org, db, "public");
  let hidden_id = find_schema_id(&source, org, db, "hidden");
  let public_orders_oid = find_table_oid(&source, org, db, public_id, "orders");
  let hidden_orders_oid = find_table_oid(&source, org, db, hidden_id, "orders");
  let hidden_items_oid = find_table_oid(&source, org, db, hidden_id, "items");
  let (status_oid, _) = find_enum_oid(&source, org, db, hidden_id, "status");
  let info_tables_oid = relation_in("information_schema", "tables")
    .expect("information_schema.tables")
    .oid;

  let mut eval = SysFuncEval::new(&ctx, &source);

  // Outside default search_path (`public`): information_schema and `hidden` are not visible.
  assert_eq!(
    eval
      .eval("pg_table_is_visible", &[oid(info_tables_oid)])
      .expect("info_schema hidden"),
    OwnedDatum::Bool(false)
  );
  assert_eq!(
    eval
      .eval("pg_table_is_visible", &[oid(hidden_items_oid)])
      .expect("hidden.items"),
    OwnedDatum::Bool(false)
  );
  assert_eq!(
    eval
      .eval("pg_type_is_visible", &[oid(status_oid)])
      .expect("hidden.status"),
    OwnedDatum::Bool(false)
  );
  assert_eq!(
    eval
      .eval("pg_function_is_visible", &[oid(99_003)])
      .expect("hidden_only"),
    OwnedDatum::Bool(false)
  );

  // Putting `hidden` ahead of `public` shadows matching signatures only.
  eval
    .eval(
      "set_config",
      &[
        text("search_path"),
        text("hidden, public, information_schema"),
        OwnedDatum::Bool(false),
      ],
    )
    .expect("set search_path");

  assert_eq!(
    eval
      .eval("pg_table_is_visible", &[oid(info_tables_oid)])
      .expect("info_schema visible"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval
      .eval("pg_table_is_visible", &[oid(hidden_items_oid)])
      .expect("hidden.items visible"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval
      .eval("pg_table_is_visible", &[oid(hidden_orders_oid)])
      .expect("hidden.orders visible"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval
      .eval("pg_table_is_visible", &[oid(public_orders_oid)])
      .expect("public.orders shadowed"),
    OwnedDatum::Bool(false)
  );
  assert_eq!(
    eval
      .eval("pg_type_is_visible", &[oid(status_oid)])
      .expect("hidden.status visible"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval
      .eval("pg_function_is_visible", &[oid(99_002)])
      .expect("hidden.calc_total(int4) visible"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval
      .eval("pg_function_is_visible", &[oid(99_001)])
      .expect("public.calc_total(int4) shadowed"),
    OwnedDatum::Bool(false)
  );
  // Different arg_ty_li overload (`calc_total(text)`) is not shadowed by `hidden.calc_total(int4)`.
  assert_eq!(
    eval
      .eval("pg_function_is_visible", &[oid(99_004)])
      .expect("public.calc_total(text) visible"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval
      .eval("pg_function_is_visible", &[oid(99_003)])
      .expect("hidden_only visible"),
    OwnedDatum::Bool(true)
  );
}

#[test]
fn explicit_pg_catalog_later_in_search_path_allows_shadowing() {
  let (source, ctx) = setup();
  let org = OrgId::new(1);
  let db = DatabaseId::new(1);
  let public_id = find_schema_id(&source, org, db, "public");
  let public_pg_class_oid = find_table_oid(&source, org, db, public_id, "pg_class");
  let (public_int4_oid, _) = find_enum_oid(&source, org, db, public_id, "int4");

  let mut eval = SysFuncEval::new(&ctx, &source);
  eval
    .eval(
      "set_config",
      &[
        text("search_path"),
        text("public, pg_catalog"),
        OwnedDatum::Bool(false),
      ],
    )
    .expect("set search_path");

  assert_eq!(
    current_schemas_text(&mut eval, false),
    "{public,pg_catalog}"
  );
  assert_eq!(current_schemas_text(&mut eval, true), "{public,pg_catalog}");

  // `public` precedes explicit `pg_catalog`, shadowing relation, type, and function.
  assert_eq!(
    eval
      .eval("pg_table_is_visible", &[oid(public_pg_class_oid)])
      .expect("public.pg_class"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval
      .eval("pg_table_is_visible", &[oid(1_259)])
      .expect("pg_catalog.pg_class shadowed"),
    OwnedDatum::Bool(false)
  );
  assert_eq!(
    eval
      .eval("pg_type_is_visible", &[oid(public_int4_oid)])
      .expect("public.int4"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval
      .eval("pg_type_is_visible", &[oid(OidMap::INT4)])
      .expect("pg_catalog.int4 shadowed"),
    OwnedDatum::Bool(false)
  );
  assert_eq!(
    eval
      .eval("pg_function_is_visible", &[oid(99_005)])
      .expect("public.version"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval
      .eval("pg_function_is_visible", &[oid(11_001)])
      .expect("pg_catalog.version shadowed"),
    OwnedDatum::Bool(false)
  );

  // Empty search_path still keeps implicit pg_catalog.
  eval
    .eval(
      "set_config",
      &[text("search_path"), text(""), OwnedDatum::Bool(false)],
    )
    .expect("set empty search_path");
  assert_eq!(current_schemas_text(&mut eval, false), "{}");
  assert_eq!(current_schemas_text(&mut eval, true), "{pg_catalog}");
  assert_eq!(
    eval
      .eval("pg_table_is_visible", &[oid(1_259)])
      .expect("pg_catalog.pg_class visible on empty path"),
    OwnedDatum::Bool(true)
  );
}

#[test]
fn dollar_user_and_pg_temp_search_path_resolution() {
  // Without an active temp schema, `pg_temp` is cleanly omitted while `$user` expands.
  let (source, ctx) = setup();
  let org = OrgId::new(1);
  let db = DatabaseId::new(1);
  let alice_id = find_schema_id(&source, org, db, "alice");
  let alice_tbl_oid = find_table_oid(&source, org, db, alice_id, "user_tbl");

  let mut eval = SysFuncEval::new(&ctx, &source);
  eval
    .eval(
      "set_config",
      &[
        text("search_path"),
        text("pg_temp, \"$user\", public"),
        OwnedDatum::Bool(false),
      ],
    )
    .expect("set search_path");
  assert_eq!(current_schemas_text(&mut eval, false), "{alice,public}");
  assert_eq!(
    current_schemas_text(&mut eval, true),
    "{pg_catalog,alice,public}"
  );
  assert_eq!(
    eval
      .eval("pg_table_is_visible", &[oid(alice_tbl_oid)])
      .expect("alice.user_tbl visible via $user"),
    OwnedDatum::Bool(true)
  );

  // With an active `pg_temp_<pid>` schema, implicit prepends before `pg_catalog` unless explicit.
  let temp_ddl = "
    CREATE SCHEMA pg_temp_4242;
    CREATE TABLE public.orders (id bigint NOT NULL);
    CREATE TABLE pg_temp_4242.orders (id bigint NOT NULL);
    CREATE TABLE pg_temp_4242.tmp_only (id bigint NOT NULL);
  ";
  let temp_snap = SchemaSnapshot::from_ddl(temp_ddl).expect("temp snapshot");
  let temp_source = SnapshotSource::from_snapshot(&temp_snap);
  let public_id = find_schema_id(&temp_source, org, db, "public");
  let temp_id = find_schema_id(&temp_source, org, db, "pg_temp_4242");
  let public_orders_oid = find_table_oid(&temp_source, org, db, public_id, "orders");
  let temp_orders_oid = find_table_oid(&temp_source, org, db, temp_id, "orders");
  let temp_only_oid = find_table_oid(&temp_source, org, db, temp_id, "tmp_only");

  let (_, temp_ctx) = setup();
  let mut temp_eval = SysFuncEval::new(&temp_ctx, &temp_source);
  assert_eq!(current_schemas_text(&mut temp_eval, false), "{public}");
  assert_eq!(
    current_schemas_text(&mut temp_eval, true),
    "{pg_temp_4242,pg_catalog,public}"
  );
  assert_eq!(
    temp_eval
      .eval("pg_table_is_visible", &[oid(temp_only_oid)])
      .expect("implicit temp_only"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    temp_eval
      .eval("pg_table_is_visible", &[oid(temp_orders_oid)])
      .expect("implicit temp orders"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    temp_eval
      .eval("pg_table_is_visible", &[oid(public_orders_oid)])
      .expect("public orders shadowed by implicit pg_temp"),
    OwnedDatum::Bool(false)
  );

  // Explicit `pg_temp` after `public` preserves explicit order and lets `public.orders` win.
  temp_eval
    .eval(
      "set_config",
      &[
        text("search_path"),
        text("public, pg_temp"),
        OwnedDatum::Bool(false),
      ],
    )
    .expect("set explicit pg_temp");
  assert_eq!(
    current_schemas_text(&mut temp_eval, false),
    "{public,pg_temp_4242}"
  );
  assert_eq!(
    current_schemas_text(&mut temp_eval, true),
    "{pg_catalog,public,pg_temp_4242}"
  );
  assert_eq!(
    temp_eval
      .eval("pg_table_is_visible", &[oid(public_orders_oid)])
      .expect("public orders visible ahead of pg_temp"),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    temp_eval
      .eval("pg_table_is_visible", &[oid(temp_orders_oid)])
      .expect("temp orders shadowed by public"),
    OwnedDatum::Bool(false)
  );
}
