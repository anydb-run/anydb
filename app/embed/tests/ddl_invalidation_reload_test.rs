//! Regression tests ensuring owner/ACL DDL statements reload evicted
//! per-DB metadata (`dir`, `tier2`, `acl`) across internal `.await` points.

use std::{rc::Rc, str::from_utf8};

use anydb::{AnyDbConfig, EmbedSqlSession, EngineCtx, PgTenantAuth, RuntimeInvalidation};
use anydb_base::{DatabaseId, EngineKind, SchemaId, TenantId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_cdc::InvalidationKey;
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq, SessionIdentity};
use anydb_pg_proto::{ExecOutput, PgResult, SqlSessionSpi};
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), String>;

fn sql<T>(out: PgResult<T>) -> Result<T, String> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))
}

async fn exec_all(session: &mut EmbedSqlSession, batch: &str) -> Result<(), String> {
  let abort = AbortSource::new();
  let token = abort.token();
  let _ = sql(
    session
      .execute_simple(batch, TimeoutBudget::empty(), &token)
      .await,
  )?;
  Ok(())
}

async fn cell_str(session: &mut EmbedSqlSession, query: &str) -> Result<Option<String>, String> {
  let abort = AbortSource::new();
  let token = abort.token();
  let mut out = sql(
    session
      .execute_simple(query, TimeoutBudget::empty(), &token)
      .await,
  )?;
  let Some(ExecOutput::RowSet(batch)) = out.pop() else {
    return Ok(None);
  };
  Ok(
    batch
      .row_li
      .first()
      .and_then(|row| row.first())
      .and_then(|cell| cell.as_ref())
      .and_then(|raw| from_utf8(raw).ok())
      .map(str::to_owned),
  )
}

async fn login(
  auth: &PgTenantAuth,
  tenant: &str,
  role: &str,
  db: &str,
) -> Result<SessionIdentity, String> {
  let abort = AbortSource::new();
  let req = EngineLoginReq {
    engine: EngineKind::Pg,
    role_name: role,
    database_name: db,
    tenant_hint: Some(tenant),
    sni_host: None,
    is_tls: false,
    default_tenant: Some(tenant),
  };
  auth
    .resolve_auth(&req, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|lookup| lookup.identity)
    .map_err(|err| format!("{err:?}"))
}

/// Applies a non-drop database invalidation and asserts the resident view stays
/// readable until the next entry point replaces it atomically.
fn evict_db(engine: &EngineCtx, tenant_id: TenantId, db_id: DatabaseId) {
  let before = engine.db_inv_gen(tenant_id, db_id);
  let _ = engine.apply_invalidation(RuntimeInvalidation::from_key(
    InvalidationKey::Database { tenant_id, db_id },
    Tso::new(100),
  ));
  assert!(
    !engine.db_loaded(tenant_id, db_id),
    "a non-drop invalidation must mark the database stale"
  );
  assert!(
    engine.db_inv_gen(tenant_id, db_id) > before,
    "a non-drop invalidation must advance the invalidation generation"
  );
  let dir = engine.dir.borrow();
  assert!(
    dir.database_meta(tenant_id, db_id).is_some(),
    "a non-drop invalidation must keep the resident database descriptor"
  );
  assert!(
    dir.table(tenant_id, db_id, "items").is_some(),
    "a non-drop invalidation must keep resident tables readable"
  );
}

#[test]
fn database_invalidation_keeps_resident_view_until_atomic_reload() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(EngineCtx::new_mock(&cfg).map_err(|e| e.to_string())?);
    let (tenant, db, ..) = engine
      .seed("ddl_inv_res", "app_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| e.to_string())?;
    let auth =
      PgTenantAuth::new(Rc::clone(&engine), 0, Some("ddl_inv_res")).map_err(|e| e.to_string())?;
    let admin_id = login(&auth, "ddl_inv_res", "admin", "app_db").await?;
    let mut admin = EmbedSqlSession::new(Rc::clone(&engine), admin_id);

    exec_all(
      &mut admin,
      "CREATE TABLE items(id bigint PRIMARY KEY);
       CREATE SEQUENCE items_seq;
       CREATE FUNCTION uid_get() RETURNS bigint LANGUAGE sql AS $$ SELECT 42 $$;",
    )
    .await?;
    assert_eq!(
      cell_str(&mut admin, "SELECT uid_get()").await?,
      Some(String::from("42"))
    );

    evict_db(&engine, tenant.tenant_id, db.db_id);
    assert!(
      engine
        .dir
        .borrow()
        .sequence_in(tenant.tenant_id, db.db_id, SchemaId::new(1), "items_seq")
        .is_some(),
      "a non-drop invalidation must keep the resident sequence cache"
    );
    assert!(
      engine
        .tier2
        .sql_function(tenant.tenant_id, db.db_id, "uid_get")
        .is_some(),
      "a non-drop invalidation must keep the resident routine cache"
    );

    assert!(
      engine
        .ensure_db_loaded(tenant.tenant_id, db.db_id, TimeoutBudget::empty())
        .await
        .map_err(|e| e.to_string())?,
      "the next entry point must reload a stale database"
    );
    assert!(engine.db_loaded(tenant.tenant_id, db.db_id));
    assert!(
      engine
        .dir
        .borrow()
        .sequence_in(tenant.tenant_id, db.db_id, SchemaId::new(1), "items_seq")
        .is_some(),
      "the atomic reload must leave the sequence resident"
    );
    assert_eq!(
      cell_str(&mut admin, "SELECT uid_get()").await?,
      Some(String::from("42"))
    );
    Ok::<(), String>(())
  })
}

#[test]
fn ddl_owner_and_grant_survive_database_eviction() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(EngineCtx::new_mock(&cfg).map_err(|e| e.to_string())?);
    let (tenant, db, ..) = engine
      .seed("ddl_inv_t", "app_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| e.to_string())?;
    let auth =
      PgTenantAuth::new(Rc::clone(&engine), 0, Some("ddl_inv_t")).map_err(|e| e.to_string())?;
    let admin_id = login(&auth, "ddl_inv_t", "admin", "app_db").await?;
    let mut admin = EmbedSqlSession::new(Rc::clone(&engine), admin_id);

    exec_all(
      &mut admin,
      "CREATE ROLE site_rw LOGIN PASSWORD 'pw';
       CREATE ROLE site_ro LOGIN PASSWORD 'pw';
       CREATE TABLE items(id bigint PRIMARY KEY);
       INSERT INTO items VALUES (42);
       CREATE FUNCTION uid_get() RETURNS bigint LANGUAGE sql AS $$ SELECT 42 $$;",
    )
    .await?;

    // Evict DB state and verify every owner/grant DDL path reloads cleanly.
    evict_db(&engine, tenant.tenant_id, db.db_id);
    exec_all(&mut admin, "ALTER SCHEMA public OWNER TO site_rw").await?;

    evict_db(&engine, tenant.tenant_id, db.db_id);
    exec_all(&mut admin, "ALTER TABLE items OWNER TO site_rw").await?;

    evict_db(&engine, tenant.tenant_id, db.db_id);
    exec_all(&mut admin, "ALTER FUNCTION uid_get() OWNER TO site_rw").await?;

    evict_db(&engine, tenant.tenant_id, db.db_id);
    exec_all(
      &mut admin,
      "ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO site_ro",
    )
    .await?;

    evict_db(&engine, tenant.tenant_id, db.db_id);
    exec_all(
      &mut admin,
      "GRANT SELECT ON ALL TABLES IN SCHEMA public TO site_ro",
    )
    .await?;

    evict_db(&engine, tenant.tenant_id, db.db_id);
    exec_all(&mut admin, "GRANT CONNECT ON DATABASE app_db TO site_ro").await?;

    evict_db(&engine, tenant.tenant_id, db.db_id);
    exec_all(&mut admin, "REASSIGN OWNED BY site_rw TO admin").await?;

    // Verify site_ro retains the granted SELECT privilege on `items`.
    let ro_id = login(&auth, "ddl_inv_t", "site_ro", "app_db").await?;
    let mut ro = EmbedSqlSession::new(Rc::clone(&engine), ro_id);
    assert_eq!(
      cell_str(&mut ro, "SELECT id::text FROM items").await?,
      Some(String::from("42"))
    );

    evict_db(&engine, tenant.tenant_id, db.db_id);
    exec_all(&mut admin, "CREATE TABLE temp_owned(id int PRIMARY KEY)").await?;
    exec_all(&mut admin, "ALTER TABLE temp_owned OWNER TO site_rw").await?;
    evict_db(&engine, tenant.tenant_id, db.db_id);
    exec_all(&mut admin, "DROP OWNED BY site_rw").await?;
    Ok::<(), String>(())
  })
}
