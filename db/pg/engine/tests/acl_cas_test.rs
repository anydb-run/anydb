//! Single-key CAS semantics of concurrent table ACL writes.
//!
//! The catalog helper is exercised directly to prove a stale read cannot lose
//! an increment, and through two concurrent sessions to prove a merged table
//! ACL record keeps every grantee.

#[path = "support/pl_sql.rs"]
mod pl_sql;
mod support;

use std::rc::Rc;

use anydb_base::{EngineKind, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::Catalog;
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq, SessionIdentity};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, PgTenantAuth};
use anydb_runtime::{AnyDbConfig, Error};
use hio::{MockRuntime, join};
use hio_sync::AbortSource;
use pl_sql::{exec_all, exec_err};
use support::SimEngine;

type TestResult = Result<(), String>;

const TENANT: &str = "rev07f3e3_acl_cas";

const _: () = {
  let _ = pl_sql::cell_str;
  let _ = pl_sql::sql::<()>;
};

/// Increments one big-endian counter through the atomic CAS helper.
async fn bump(catalog: &Catalog<MockTiKvClient>, key: &[u8]) -> Result<(), Error> {
  catalog
    .update_raw_with_retry(key, TimeoutBudget::empty(), |current| {
      let value = current.map_or(0_u64, |raw| {
        let mut buf = [0_u8; 8];
        let len = raw.len().min(buf.len());
        buf[..len].copy_from_slice(&raw[..len]);
        u64::from_be_bytes(buf)
      });
      Ok(Some(value.saturating_add(1).to_be_bytes().to_vec()))
    })
    .await
}

#[test]
fn update_raw_with_retry_absorbs_conflicts_without_losing_writes() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let engine = support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?;
    let cat_a = Catalog::new(engine.backend.clone()).map_err(|e| e.to_string())?;
    let cat_b = Catalog::new(engine.backend.clone()).map_err(|e| e.to_string())?;
    let key = b"acl/cas/counter";
    let worker_a = async {
      for _ in 0..4 {
        bump(&cat_a, key).await.map_err(|e| e.to_string())?;
      }
      Ok::<(), String>(())
    };
    let worker_b = async {
      for _ in 0..4 {
        bump(&cat_b, key).await.map_err(|e| e.to_string())?;
      }
      Ok::<(), String>(())
    };
    let (a, b) = join(worker_a, worker_b).await;
    a?;
    b?;
    let raw = cat_a
      .get_raw(key, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?
      .ok_or("counter missing")?;
    let value = u64::from_be_bytes(raw.as_slice().try_into().map_err(|_| "bad counter")?);
    assert_eq!(value, 8, "every concurrent increment must survive");
    Ok(())
  })
}

#[test]
fn update_raw_with_retry_replays_a_transient_conflict() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let engine = support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?;
    let cat = Catalog::new(engine.backend.clone()).map_err(|e| e.to_string())?;
    let key = b"acl/cas/retry";
    engine
      .sim_cluster()
      .ok_or("mock cluster")?
      .inject_prewrite_conflict();
    bump(&cat, key).await.map_err(|e| e.to_string())?;
    let raw = cat
      .get_raw(key, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?
      .ok_or("counter missing")?;
    let value = u64::from_be_bytes(raw.as_slice().try_into().map_err(|_| "bad counter")?);
    assert_eq!(value, 1, "a retried update must apply exactly once");
    Ok(())
  })
}

async fn login(auth: &PgTenantAuth<MockTiKvClient>, role: &str) -> Result<SessionIdentity, String> {
  let abort = AbortSource::new();
  let req = EngineLoginReq {
    engine: EngineKind::Pg,
    role_name: role,
    database_name: "main_db",
    tenant_hint: Some(TENANT),
    sni_host: None,
    is_tls: false,
    default_tenant: Some(TENANT),
  };
  auth
    .resolve_auth(&req, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|lookup| lookup.identity)
    .map_err(|err| format!("{err:?}"))
}

#[test]
fn concurrent_grants_keep_every_grantee_in_one_table_record() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
    let (tenant, db, ..) = engine
      .seed(TENANT, "main_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| e.to_string())?;
    let auth = PgTenantAuth::new(Rc::clone(&engine), 0, Some(TENANT)).map_err(|e| e.to_string())?;
    let admin_id = login(&auth, "admin").await?;
    let mut admin = EmbedSqlSession::new(Rc::clone(&engine), admin_id.clone());
    exec_all(
      &mut admin,
      r#"
      CREATE ROLE grant_a LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      CREATE ROLE grant_b LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT ON DATABASE main_db TO grant_a, grant_b;
      GRANT USAGE ON SCHEMA public TO grant_a, grant_b;
      CREATE TABLE cas_t (id int8 PRIMARY KEY);
      "#,
    )
    .await?;
    let mut sess_a = EmbedSqlSession::new(Rc::clone(&engine), admin_id.clone());
    let mut sess_b = EmbedSqlSession::new(Rc::clone(&engine), admin_id);
    let (a, b) = join(
      exec_all(&mut sess_a, "GRANT SELECT ON cas_t TO grant_a"),
      exec_all(&mut sess_b, "GRANT INSERT ON cas_t TO grant_b"),
    )
    .await;
    a?;
    b?;

    // A cold reload rebuilds both grants from the single merged record.
    engine.mark_db_stale(tenant.tenant_id, db.db_id, 0, None);
    engine
      .ensure_db_loaded(tenant.tenant_id, db.db_id, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?;
    // `GRANT` enabled strict ACL enforcement, so each grantee keeps exactly
    // the privilege its own statement persisted.
    let grant_a_id = login(&auth, "grant_a").await?;
    let mut grant_a = EmbedSqlSession::new(Rc::clone(&engine), grant_a_id);
    exec_all(&mut grant_a, "SELECT * FROM cas_t").await?;
    assert_eq!(
      exec_err(&mut grant_a, "INSERT INTO cas_t VALUES (1)").await?,
      "42501"
    );
    let grant_b_id = login(&auth, "grant_b").await?;
    let mut grant_b = EmbedSqlSession::new(Rc::clone(&engine), grant_b_id);
    exec_all(&mut grant_b, "INSERT INTO cas_t VALUES (1)").await?;
    assert_eq!(
      exec_err(&mut grant_b, "SELECT * FROM cas_t").await?,
      "42501"
    );
    Ok(())
  })
}
