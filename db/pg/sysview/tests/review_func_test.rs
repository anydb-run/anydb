//! Regression coverage for the `07f3d` review fixes.

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, OwnedDatum, RoleId, RoleScope, SqlArray, TenantId,
  TimeoutCeiling,
};
use anydb_pg_binder::SchemaSnapshotExt;
use anydb_plan::SchemaSnapshot;
use anydb_sysview::{SessionAuth, SnapshotSource, SysContext, SysFuncEval};

fn setup() -> (SnapshotSource, SysContext) {
  let snapshot =
    SchemaSnapshot::from_ddl("CREATE TABLE public.orders (id bigint);").expect("snapshot");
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

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn role(id: u64, name: &str, scope: RoleScope) -> anydb_tenant::TenantRole {
  anydb_tenant::TenantRole {
    tenant_id: TenantId::new(1),
    role_id: RoleId::new(id),
    engine: EngineKind::Pg,
    pg_oid: 9_000 + id as u32,
    name: name.into(),
    credential: AuthCredential::None,
    scope,
    allowed_db_id: Some(DatabaseId::new(1)),
    can_login: true,
    can_create_db: false,
    can_create_role: false,
    bypass_rls: false,
    can_replicate: false,
    conn_limit: -1,
    valid_until_us: None,
    timeout_ceiling: TimeoutCeiling::default(),
  }
}

#[test]
fn format_handles_temporal_and_binary_datums() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  let cases = [
    (OwnedDatum::Date(0), "1970-01-01"),
    (OwnedDatum::Time(3_600_000_000), "01:00:00"),
    (OwnedDatum::TimeTz(0, 3_600), "00:00:00+01:00"),
    (OwnedDatum::Bytea(vec![0xde_u8, 0xad].into()), "\\xdead"),
    (
      OwnedDatum::Array(SqlArray::from_text_slice(&["a", "b"]).expect("array")),
      "{a,b}",
    ),
  ];
  for (value, expected) in cases {
    let got = eval
      .eval("format", &[text("%s"), value])
      .expect("format %s");
    assert_eq!(got, text(expected));
  }
}

#[test]
fn terminate_backend_is_strict_and_rejects_negative_timeout() {
  let (source, ctx) = setup();
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    eval
      .eval("pg_terminate_backend", &[int(4242), OwnedDatum::Null])
      .expect("strict null"),
    OwnedDatum::Null
  );
  let err = eval
    .eval("pg_terminate_backend", &[int(4242), int(-1)])
    .expect_err("negative timeout");
  assert_eq!(err.sqlstate(), "22023");
  let err = eval
    .eval("pg_terminate_backend", &[int(4242), text("soon")])
    .expect_err("non-integer timeout");
  assert_eq!(err.sqlstate(), "22023");
}

#[test]
fn has_role_validates_privileges_and_resolves_multi_hop_membership() {
  let (source, ctx) = setup();
  let source = source
    .with_role_li(vec![
      role(1, "alice", RoleScope::DatabaseScoped),
      role(2, "mid", RoleScope::DatabaseScoped),
      role(3, "boss", RoleScope::DatabaseScoped),
    ])
    .with_role_member_li(vec![(String::from("boss"), String::from("mid"))]);
  // One edge lives in the session context and one in the catalog source; the
  // combined traversal must connect them.
  let ctx = ctx.with_role_member_li(vec![(String::from("mid"), String::from("alice"))]);
  let mut eval = SysFuncEval::new(&ctx, &source);
  assert_eq!(
    eval
      .eval(
        "pg_has_role",
        &[text("alice"), text("boss"), text("MEMBER, USAGE")]
      )
      .expect("multi-hop membership"),
    OwnedDatum::Bool(true)
  );
  let err = eval
    .eval(
      "pg_has_role",
      &[text("alice"), text("boss"), text("SUPERUSER")],
    )
    .expect_err("invalid privilege");
  assert_eq!(err.sqlstate(), "22023");
  let err = eval
    .eval(
      "pg_has_role",
      &[text("alice"), text("ghost"), text("MEMBER")],
    )
    .expect_err("missing role");
  assert_eq!(err.sqlstate(), "42704");
}

#[test]
fn namespace_resolution_folds_only_unquoted_identifiers() {
  use anydb_exec::SysViewHostSpi;
  use anydb_sysview::PgSysViewProvider;

  let (source, ctx) = setup();
  let provider = PgSysViewProvider::new(ctx, source);
  assert_eq!(
    provider
      .resolve_namespace_id("pg_catalog")
      .expect("builtin"),
    11
  );
  assert_eq!(
    provider.resolve_namespace_id("PG_CATALOG").expect("folded"),
    11
  );
  assert_eq!(
    provider
      .resolve_namespace_id("\"pg_catalog\"")
      .expect("quoted"),
    11
  );
  assert!(provider.resolve_namespace_id("\"PG_CATALOG\"").is_err());
  let public = provider.resolve_namespace_id("public").expect("public");
  assert_eq!(
    provider
      .resolve_namespace_id("PUBLIC")
      .expect("folded public"),
    public
  );
  assert_eq!(
    provider
      .resolve_namespace_id("\"public\"")
      .expect("quoted public"),
    public
  );
  assert!(provider.resolve_namespace_id("\"PUBLIC\"").is_err());
}
