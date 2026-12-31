//! SQL boundary tests for `anydb.valkey_enable()` (`VK1_03`).

use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutCeiling};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbConfig, CreateRoleSpec, EmbedSqlSession, EngineCtx, PgModule, QueryOutcome,
  auth::try_auth_lookup,
};
use anydb_spi_tenant::CapMask;
use anydb_spi_type::EngineMask;
use anydb_tenant::TenantPlane;
use hio::MockRuntime;

#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use simple::{exec, try_exec};

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;
type RealPlane = TenantPlane<ScopedMemKvStore>;
type RealEngine = EngineCtx<ScopedMemKvStore, RealPlane>;

const SQLSTATE_INSUFFICIENT_PRIVILEGE: &str = "42501";

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

fn resource_id(out: &QueryOutcome) -> TestResult<u64> {
  let text = cell(out, 0, 0);
  let raw = text
    .strip_prefix("{\"resource_id\":")
    .and_then(|s| s.strip_suffix('}'))
    .ok_or("unexpected valkey_enable payload")?;
  Ok(raw.parse()?)
}

fn real_engine() -> TestResult<(Rc<RealEngine>, MockKvCluster)> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let store = cluster.scoped(keyspace.clone());
  let plane = Rc::new(TenantPlane::new(store.clone())?);
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
    store, keyspace, plane, &cfg,
  )?);
  let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
  engine.register_static_schemas(&pg_schemas);
  Ok((engine, cluster))
}

#[test]
fn valkey_enable_sql_boundaries_and_isolation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, _cluster) = real_engine()?;
    engine
      .tenant_plane()
      .bootstrap_root(EngineMask::ALL)
      .await?;
    let (org_a, db_a, role_a) = engine
      .seed(
        "vk103_org_a",
        "vk103_db_a",
        "vk103_admin_a",
        TimeoutCeiling::default(),
      )
      .await?;
    let tid_a = org_a.tenant_id;
    let role_a_id = role_a.role_id.get();
    let org_a_id = OrgId::new(org_a.tenant_id);
    let db_b = engine
      .ensure_database(org_a_id, "vk103_db_b", role_a.role_id)
      .await?;
    let role_b = engine
      .create_role(CreateRoleSpec::login(
        org_a_id,
        db_b.db_id,
        "vk103_admin_b",
        true,
        CapMask::ALL,
        None,
      ))
      .await?;
    let plain_a = engine
      .create_role(CreateRoleSpec::login(
        org_a_id,
        db_a.db_id,
        "vk103_plain_a",
        false,
        CapMask::EMPTY,
        None,
      ))
      .await?;
    let (org_c, db_c, role_c) = engine
      .seed(
        "vk103_org_c",
        "vk103_db_c",
        "vk103_admin_c",
        TimeoutCeiling::default(),
      )
      .await?;

    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a.clone(), db_a.clone(), role_a.clone())?.identity,
    );
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a.clone(), db_b, role_b)?.identity,
    );
    let mut sess_plain = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a, db_a, plain_a)?.identity,
    );
    let mut sess_c = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_c.clone(), db_c.clone(), role_c.clone())?.identity,
    );

    // 1. Idempotent enable returns the same resource in one database.
    let id_a = resource_id(&exec(&mut sess_a, "SELECT anydb.valkey_enable()::text").await?)?;
    let repeat = resource_id(&exec(&mut sess_a, "SELECT anydb.valkey_enable()::text").await?)?;
    assert_eq!(id_a, repeat);

    // 2. Another database in the same tenant sees the same resource and ACL rows.
    let id_b = resource_id(&exec(&mut sess_b, "SELECT anydb.valkey_enable()::text").await?)?;
    assert_eq!(id_a, id_b);
    let acl_sql = format!(
      "SELECT anydb.valkey_acl_set({}::bigint, 2, 'team:', 7::bigint)::text",
      role_a.role_id.get()
    );
    exec(&mut sess_a, &acl_sql).await?;
    let acl_rows = exec(&mut sess_b, "SELECT cap_mask, db_id FROM anydb.valkey_acl").await?;
    assert_eq!(cell(&acl_rows, 0, 0), "7");
    assert_eq!(cell(&acl_rows, 0, 1), "2");
    exec(&mut sess_a, "SELECT anydb.valkey_replica_set('localhost', 6380)::text").await?;
    let replica_rows = exec(&mut sess_b, "SELECT host, port FROM anydb.valkey_replica").await?;
    assert_eq!(cell(&replica_rows, 0, 0), "localhost");
    assert_eq!(cell(&replica_rows, 0, 1), "6380");

    // 3. Another tenant has an isolated resource and cannot see tenant A's ACL rows.
    let id_c = resource_id(&exec(&mut sess_c, "SELECT anydb.valkey_enable()::text").await?)?;
    assert_ne!(id_a, id_c);
    let rows_c = exec(&mut sess_c, "SELECT cap_mask FROM anydb.valkey_acl").await?;
    assert!(rows_c.row_li.is_empty());
    let replica_rows_c = exec(&mut sess_c, "SELECT host FROM anydb.valkey_replica").await?;
    assert!(replica_rows_c.row_li.is_empty());

    // 4. A caller without TENANT_ADMIN is denied with 42501.
    let Err(denied_try) = try_exec(&mut sess_plain, "SELECT anydb.valkey_enable()").await else {
      return Err("expected non-admin valkey_enable rejection".into());
    };
    assert_eq!(
      denied_try.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE,
      "unexpected non-admin state"
    );
    let denied_acl_sql = format!(
      "SELECT anydb.valkey_acl_set({role_a_id}::bigint, 0, 'team:', 7::bigint)"
    );
    let Err(denied_acl) = try_exec(&mut sess_plain, &denied_acl_sql).await else {
      return Err("expected non-admin valkey_acl_set rejection".into());
    };
    assert_eq!(
      denied_acl.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE,
      "unexpected non-admin valkey_acl_set state"
    );

    // 5. Direct writes to Valkey control-plane static tables return 42501.
    for sql in [
      String::from("UPDATE anydb.valkey_acl SET cap_mask = 0"),
      String::from("DELETE FROM anydb.valkey_acl"),
      format!(
        "INSERT INTO anydb.valkey_acl (tenant_id, resource_id, principal_id, db_id, key_prefix, cap_mask) VALUES ({tid_a}, {id_a}, {role_a_id}, 0, '\\x'::bytea, 7)"
      ),
      format!(
        "INSERT INTO anydb.valkey_replica (tenant_id, resource_id, host, port) VALUES ({tid_a}, {id_a}, 'localhost', 6380)"
      ),
      String::from("UPDATE anydb.valkey_replica SET host = 'forged'"),
      String::from("DELETE FROM anydb.valkey_replica"),
    ] {
      let Err(err) = try_exec(&mut sess_a, &sql).await else {
        return Err(format!("expected direct write rejection: {sql}").into());
      };
      assert_eq!(err.sqlstate, SQLSTATE_INSUFFICIENT_PRIVILEGE, "{sql}");
    }
    TestResult::Ok(())
  }))
}
