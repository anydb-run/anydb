//! PostgreSQL 19 system function evaluation.

use anydb_base::{DatabaseId, RoleId, RoleScope, TenantId, TimeoutCeiling};
use anydb_pg_binder::SchemaSnapshotExt;
use anydb_pg_err::OidMap;
use anydb_plan::SchemaSnapshot;
use anydb_sysview::{
  FuncValue, MetaSource, SessionAuth, SnapshotSource, SysContext, SysFuncEval, UsageCounter,
  UsageSnapshot, oid::snapshot_oid_map,
};

const DDL: &str = "CREATE TABLE public.orders (id bigint NOT NULL, name text);";

fn setup() -> (SnapshotSource, SysContext) {
  let snapshot = SchemaSnapshot::from_ddl(DDL).expect("snapshot");
  let source = SnapshotSource::from_snapshot(&snapshot);
  let session = SessionAuth::database_scoped(
    TenantId::new(1),
    DatabaseId::new(1),
    RoleId::new(10),
    "anydb",
    "tenant_a",
    "alice",
  );
  (source, SysContext::new(session, 1_700_000_000, 4242))
}

fn table_oid(source: &SnapshotSource) -> u32 {
  source
    .table_at(TenantId::new(1), DatabaseId::new(1), 0)
    .expect("table")
    .meta
    .pg_oid
}

#[test]
fn version_and_database_identity() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    eval.eval("version", &[]).expect("version"),
    FuncValue::Text(String::from("PostgreSQL 19.0 on anydb 0.1"))
  );
  assert_eq!(
    eval.eval("current_database", &[]).expect("database"),
    FuncValue::Text(String::from("anydb"))
  );
  assert_eq!(
    eval.eval("current_schema", &[]).expect("schema"),
    FuncValue::Text(String::from("public"))
  );
  let FuncValue::Array(with_implicit) = eval
    .eval("current_schemas", &[FuncValue::Bool(true)])
    .expect("schemas")
  else {
    panic!("current_schemas must return an array");
  };
  assert_eq!(with_implicit.to_string(), "{pg_catalog,public}");
  let FuncValue::Array(without_implicit) = eval
    .eval("current_schemas", &[FuncValue::Bool(false)])
    .expect("schemas without implicit")
  else {
    panic!("current_schemas must return an array");
  };
  assert_eq!(without_implicit.to_string(), "{public}");
  assert_eq!(
    eval.eval("current_tenant", &[]).expect("tenant"),
    FuncValue::Text(String::from("tenant_a"))
  );
  assert_eq!(
    eval.eval("pg_backend_pid", &[]).expect("pid"),
    FuncValue::Int(4242)
  );
  assert_eq!(
    eval.eval("pg_is_in_recovery", &[]).expect("recovery"),
    FuncValue::Bool(false)
  );
}

#[test]
fn guc_function_roundtrip_set_config() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    eval
      .eval(
        "current_setting",
        &[FuncValue::Text(String::from("TimeZone"))]
      )
      .expect("setting"),
    FuncValue::Text(String::from("UTC"))
  );
  let changed = eval
    .eval(
      "set_config",
      &[
        FuncValue::Text(String::from("TimeZone")),
        FuncValue::Text(String::from("Asia/Shanghai")),
        FuncValue::Bool(false),
      ],
    )
    .expect("set_config");
  assert_eq!(changed, FuncValue::Text(String::from("Asia/Shanghai")));
  assert_eq!(
    eval
      .eval(
        "current_setting",
        &[FuncValue::Text(String::from("timezone"))]
      )
      .expect("setting after set_config"),
    FuncValue::Text(String::from("Asia/Shanghai"))
  );
  assert_eq!(
    eval
      .eval(
        "current_setting",
        &[
          FuncValue::Text(String::from("does_not_exist")),
          FuncValue::Bool(true),
        ],
      )
      .expect("missing_ok"),
    FuncValue::Null
  );
}

#[test]
fn deparse_and_quoting_function() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    eval
      .eval("quote_ident", &[FuncValue::Text(String::from("Order"))])
      .expect("quote_ident"),
    FuncValue::Text(String::from("\"Order\""))
  );
  assert_eq!(
    eval
      .eval("quote_literal", &[FuncValue::Text(String::from("it's"))])
      .expect("quote_literal"),
    FuncValue::Text(String::from("'it''s'"))
  );
  assert_eq!(
    eval
      .eval(
        "pg_get_expr",
        &[
          FuncValue::Text(String::from("a + 1")),
          FuncValue::Int(16_400),
          FuncValue::Bool(false),
        ],
      )
      .expect("pg_get_expr"),
    FuncValue::Text(String::from("(a + 1)"))
  );
  let viewdef = eval
    .eval(
      "pg_get_viewdef",
      &[FuncValue::Text(String::from("SELECT a FROM public.t"))],
    )
    .expect("pg_get_viewdef");
  assert!(matches!(viewdef, FuncValue::Text(text) if text.contains("SELECT")));
  assert_eq!(
    eval
      .eval(
        "format_type",
        &[
          FuncValue::Int(i64::from(OidMap::VARCHAR)),
          FuncValue::Int(14),
        ],
      )
      .expect("format_type"),
    FuncValue::Text(String::from("character varying(10)"))
  );
}

#[test]
fn size_privilege_and_publication_helper() {
  let (source, ctx) = setup();
  let oid = table_oid(&source);
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    eval
      .eval(
        "pg_relation_is_publishable",
        &[FuncValue::Int(i64::from(oid))]
      )
      .expect("publishable"),
    FuncValue::Bool(true)
  );
  assert_eq!(
    eval
      .eval(
        "has_table_privilege",
        &[
          FuncValue::Int(i64::from(oid)),
          FuncValue::Text(String::from("SELECT")),
        ],
      )
      .expect("privilege"),
    FuncValue::Bool(true)
  );
  assert_eq!(
    eval
      .eval("obj_description", &[FuncValue::Int(i64::from(oid))],)
      .expect("description"),
    FuncValue::Null
  );
  assert_eq!(
    eval
      .eval("pg_size_pretty", &[FuncValue::Int(10_240)])
      .expect("pretty"),
    FuncValue::Text(String::from("10 kB"))
  );
  assert_eq!(
    eval
      .eval(
        "to_regclass",
        &[FuncValue::Text(String::from("public.orders"))],
      )
      .expect("to_regclass"),
    FuncValue::Int(i64::from(oid))
  );
  assert_eq!(
    eval
      .eval("pg_typeof", &[FuncValue::Int(1)])
      .expect("type of"),
    FuncValue::Text(String::from("int8"))
  );
}

#[test]
fn catalog_definition_function_delegate_to_gen() {
  let snapshot =
    SchemaSnapshot::from_ddl(
      "CREATE TABLE public.orders (id bigint PRIMARY KEY, name text); CREATE INDEX orders_name_idx ON public.orders (name);",
    )
      .expect("snapshot");
  let source = SnapshotSource::from_snapshot(&snapshot);
  let tenant = TenantId::new(1);
  let db = DatabaseId::new(1);
  let table = source.table_at(tenant, db, 0).expect("table");
  let index_oid = table.meta.index_li.first().expect("index").pg_oid;
  let session =
    SessionAuth::database_scoped(tenant, db, RoleId::new(10), "anydb", "tenant_a", "alice");
  let ctx = SysContext::new(session, 1_700_000_000, 4242);
  let constraint_oid = snapshot_oid_map(&source, &ctx)
    .constraint(table.meta.pg_oid, 0)
    .expect("constraint oid");
  let mut eval = SysFuncEval::new(&ctx, &source);

  let indexdef = eval
    .eval("pg_get_indexdef", &[FuncValue::Int(i64::from(index_oid))])
    .expect("indexdef");
  assert!(matches!(indexdef, FuncValue::Text(text) if text.contains("CREATE")));

  let constraintdef = eval
    .eval(
      "pg_get_constraintdef",
      &[FuncValue::Int(i64::from(constraint_oid))],
    )
    .expect("constraintdef");
  assert!(matches!(constraintdef, FuncValue::Text(text) if text.contains("PRIMARY KEY")));

  let functiondef = eval
    .eval("pg_get_functiondef", &[FuncValue::Int(11_001)])
    .expect("functiondef");
  assert!(
    matches!(functiondef, FuncValue::Text(text) if text.contains("CREATE OR REPLACE FUNCTION"))
  );
  let args = eval
    .eval("pg_get_function_arguments", &[FuncValue::Int(11_001)])
    .expect("arguments");
  assert_eq!(args, FuncValue::Text(String::new()));
  let result = eval
    .eval("pg_get_function_result", &[FuncValue::Int(11_001)])
    .expect("result");
  assert_eq!(result, FuncValue::Text(String::from("text")));
  assert!(
    eval
      .eval("pg_get_partkeydef", &[FuncValue::Int(11_001)])
      .is_err()
  );
}

#[test]
fn unknown_function_is_reported() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert!(eval.eval("no_such_function", &[]).is_err());
}

#[test]
fn pg_get_viewdef_accepts_an_oid() {
  let (source, ctx) = setup();
  let source = source.with_view_definition(101, "SELECT 1 AS id");
  let mut eval = SysFuncEval::new(&ctx, &source);
  let def = eval
    .eval("pg_get_viewdef", &[FuncValue::Int(101)])
    .expect("viewdef by oid");
  assert!(matches!(def, FuncValue::Text(text) if text.contains("SELECT 1 AS id")));
  let def = eval
    .eval(
      "pg_get_viewdef",
      &[FuncValue::Int(101), FuncValue::Bool(true)],
    )
    .expect("pretty viewdef by oid");
  assert!(matches!(def, FuncValue::Text(text) if text.contains("SELECT")));
  assert!(eval.eval("pg_get_viewdef", &[FuncValue::Int(999)]).is_err());
}

#[test]
fn to_regclass_resolves_virtual_and_search_path_relations() {
  let (source, ctx) = setup();
  let orders = table_oid(&source);
  let mut eval = SysFuncEval::new(&ctx, &source);
  for (name, oid) in [
    ("pg_catalog.pg_class", 1_259_u32),
    ("information_schema.tables", 9_101),
    ("pg_class", 1_259),
    ("public.orders", orders),
  ] {
    assert_eq!(
      eval
        .eval("to_regclass", &[FuncValue::Text(String::from(name))])
        .expect("to_regclass"),
      FuncValue::Int(i64::from(oid)),
      "{name}"
    );
  }
}

#[test]
fn pg_database_size_searches_visible_databases_and_handles_missing() {
  let (source, mut ctx) = setup();
  ctx.usage = UsageSnapshot {
    current_li: vec![UsageCounter {
      tenant_id: TenantId::new(1),
      db_id: DatabaseId::new(1),
      storage_byte: 1_000,
      index_byte: 200,
      ..UsageCounter::default()
    }],
    ..UsageSnapshot::default()
  };
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    eval
      .eval("pg_database_size", &[FuncValue::Int(1)])
      .expect("database size"),
    FuncValue::Int(1_200)
  );
  assert_eq!(
    eval
      .eval("pg_database_size", &[FuncValue::Int(999)])
      .expect("unknown oid"),
    FuncValue::Null
  );
  let err = eval
    .eval(
      "pg_database_size",
      &[FuncValue::Text(String::from("missing"))],
    )
    .expect_err("unknown database name");
  assert_eq!(err.sqlstate(), "3D000");
}

#[test]
fn current_schema_resolves_first_existing_entry_in_search_path() {
  let snapshot =
    SchemaSnapshot::from_ddl("CREATE SCHEMA s1; CREATE TABLE s1.t (id int8);").expect("snapshot");
  let source = SnapshotSource::from_snapshot(&snapshot);
  let session = SessionAuth::database_scoped(
    TenantId::new(1),
    DatabaseId::new(1),
    RoleId::new(10),
    "anydb",
    "tenant_a",
    "alice",
  );
  let mut ctx = SysContext::new(session, 1_700_000_000, 4242);
  if let Some((_, val)) = ctx
    .setting_li
    .iter_mut()
    .find(|(name, _)| name == "search_path")
  {
    *val = String::from("missing_schema, s1, public");
  }
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    eval.eval("current_schema", &[]).expect("current_schema"),
    FuncValue::Text(String::from("s1"))
  );
}

#[test]
fn niladic_role_catalog_and_null_strict_inputs() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    eval.eval("current_user", &[]).expect("current_user"),
    FuncValue::Text(String::from("alice"))
  );
  assert_eq!(
    eval.eval("session_user", &[]).expect("session_user"),
    FuncValue::Text(String::from("alice"))
  );
  assert_eq!(
    eval.eval("current_catalog", &[]).expect("current_catalog"),
    FuncValue::Text(String::from("anydb"))
  );
  for func in [
    "format_type",
    "pg_get_expr",
    "pg_get_indexdef",
    "pg_get_viewdef",
    "pg_table_size",
    "pg_size_pretty",
    "quote_ident",
  ] {
    assert_eq!(
      eval.eval(func, &[FuncValue::Null]).expect(func),
      FuncValue::Null,
      "{func}(NULL)"
    );
  }
}

#[test]
fn advisory_null_strict_and_unlock_all_preserves_xact() {
  use std::{cell::RefCell, rc::Rc};

  use anydb_sysview::AdvisoryLockState;

  let (source, mut ctx1) = setup();
  let (_, mut ctx2) = setup();
  ctx2.backend_pid = 4243;
  let shared = Rc::new(RefCell::new(AdvisoryLockState::new()));
  ctx1 = ctx1.with_advisory(Rc::clone(&shared));
  ctx2 = ctx2.with_advisory(Rc::clone(&shared));

  let mut eval1 = SysFuncEval::new(&ctx1, &source);
  for func in [
    "pg_advisory_lock",
    "pg_advisory_xact_lock",
    "pg_try_advisory_lock",
    "pg_try_advisory_xact_lock",
    "pg_advisory_unlock",
  ] {
    assert_eq!(
      eval1.eval(func, &[FuncValue::Null]).expect(func),
      FuncValue::Null
    );
  }
  assert_eq!(
    eval1
      .eval(
        "pg_try_advisory_lock",
        &[FuncValue::Int(1), FuncValue::Null]
      )
      .expect("2-arg null"),
    FuncValue::Null
  );

  // Blocking lock returns Null (SQL Void) when acquired.
  assert_eq!(
    eval1
      .eval("pg_advisory_lock", &[FuncValue::Int(10)])
      .expect("session lock"),
    FuncValue::Null
  );
  assert_eq!(
    eval1
      .eval("pg_advisory_xact_lock", &[FuncValue::Int(20)])
      .expect("xact lock"),
    FuncValue::Null
  );
  assert_eq!(
    eval1
      .eval("pg_advisory_unlock_all", &[])
      .expect("unlock all"),
    FuncValue::Bool(true)
  );

  // Session lock 10 is released, xact lock 20 remains held until release_xact.
  let mut eval2 = SysFuncEval::new(&ctx2, &source);
  assert_eq!(
    eval2
      .eval("pg_try_advisory_lock", &[FuncValue::Int(10)])
      .expect("try 10"),
    FuncValue::Bool(true)
  );
  assert_eq!(
    eval2
      .eval("pg_try_advisory_lock", &[FuncValue::Int(20)])
      .expect("try 20"),
    FuncValue::Bool(false)
  );

  // Blocking acquire against another session registers advisory_wait and fails with LockNotAvailable.
  assert!(
    eval2
      .eval("pg_advisory_lock", &[FuncValue::Int(20)])
      .is_err()
  );
  assert!(ctx2.advisory_wait.borrow().is_some());

  shared
    .borrow_mut()
    .release_xact(u64::try_from(ctx1.backend_pid).unwrap_or(0));
  assert_eq!(
    eval2
      .eval("pg_try_advisory_lock", &[FuncValue::Int(20)])
      .expect("try 20 after release_xact"),
    FuncValue::Bool(true)
  );
}

#[test]
fn pg_proc_and_functiondef_reflect_routine_meta() {
  use anydb_sysview::source::RoutineMeta;

  let (source, ctx) = setup();
  let source = source.with_routine_li(vec![RoutineMeta {
    oid: 99_001,
    name: String::from("add_nums"),
    namespace_oid: 2200,
    arg_ty_li: vec![23, 23],
    arg_name_li: vec![String::from("a"), String::from("b")],
    rettype: 23,
    kind: 'f',
    retset: false,
    volatile: 'i',
    strict: true,
    lang: 14,
    src: String::from("SELECT $1 + $2"),
  }]);
  let mut eval = SysFuncEval::new(&ctx, &source);
  let def = eval
    .eval("pg_get_functiondef", &[FuncValue::Int(99_001)])
    .expect("functiondef");
  let FuncValue::Text(def_str) = def else {
    panic!("expected text");
  };
  assert!(def_str.contains("add_nums"));
  assert_eq!(
    eval
      .eval("pg_get_function_arguments", &[FuncValue::Int(99_001)])
      .expect("args"),
    FuncValue::Text(String::from("a integer, b integer"))
  );
  assert_eq!(
    eval
      .eval(
        "pg_get_function_identity_arguments",
        &[FuncValue::Int(99_001)],
      )
      .expect("id args"),
    FuncValue::Text(String::from("a integer, b integer"))
  );
  assert_eq!(
    eval
      .eval("pg_get_function_result", &[FuncValue::Int(99_001)])
      .expect("result"),
    FuncValue::Text(String::from("integer"))
  );
}

#[test]
fn pg_get_userbyid_resolves_catalog_roles() {
  let (source, ctx) = setup();
  let source = source.with_role_li(vec![anydb_catalog::RoleMeta {
    role_id: RoleId::new(10),
    tenant_id: TenantId::new(1),
    pg_oid: 1_010,
    name: "alice".into(),
    scope: RoleScope::DatabaseScoped,
    allowed_db_id: Some(DatabaseId::new(1)),
    can_login: true,
    can_create_db: false,
    can_create_role: false,
    bypass_rls: false,
    can_replicate: false,
    conn_limit: -1,
    valid_until_us: None,
    scram_verifier: None,
    timeout_ceiling: TimeoutCeiling::default(),
  }]);
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    eval
      .eval("pg_get_userbyid", &[FuncValue::Int(1_010)])
      .expect("userbyid"),
    FuncValue::Text(String::from("alice"))
  );
  assert_eq!(
    eval
      .eval("pg_get_userbyid", &[FuncValue::Int(9_999)])
      .expect("unknown userbyid"),
    FuncValue::Text(String::from("alice"))
  );
}
