//! Peer-node cold reload of `ALTER ROLE ... RESET role`.
//!
//! A tenant-wide startup role is stored under `(tenant_id, 0, 0)`; a reload
//! must treat that namespace as authoritative and drop every previous entry
//! before inserting the loaded set, otherwise a reset role survives as a ghost
//! on another node.

#[path = "support/pl_sql.rs"]
mod pl_sql;
mod support;

use std::rc::Rc;

use anydb_base::{EngineKind, TimeoutBudget, TimeoutCeiling};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq, SessionIdentity};
use anydb_kv_mock::MockTiKvClient;
use anydb_pg_engine::{EmbedSqlSession, PgTenantAuth};
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;
use pl_sql::{cell_str, exec_all};
use support::SimEngine;

type TestResult = Result<(), String>;

const _: () = {
  let _ = pl_sql::exec_err;
  let _ = pl_sql::sql::<()>;
};

const TENANT: &str = "rev07f3e3_role_reset";

async fn login(
  auth: &PgTenantAuth<MockTiKvClient>,
  role: &str,
  db: &str,
) -> Result<SessionIdentity, String> {
  let abort = AbortSource::new();
  let req = EngineLoginReq {
    engine: EngineKind::Pg,
    role_name: role,
    database_name: db,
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
fn peer_reload_drops_a_reset_tenant_wide_startup_role() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default()).map_err(|e| e.to_string())?);
    let (tenant, db, ..) = engine
      .seed(TENANT, "main_db", "admin", TimeoutCeiling::default())
      .await
      .map_err(|e| e.to_string())?;
    let auth = PgTenantAuth::new(Rc::clone(&engine), 0, Some(TENANT)).map_err(|e| e.to_string())?;
    let admin_id = login(&auth, "admin", "main_db").await?;
    let mut admin = EmbedSqlSession::new(Rc::clone(&engine), admin_id);
    exec_all(
      &mut admin,
      r#"
      CREATE ROLE sess_r NOLOGIN;
      CREATE ROLE sess_u LOGIN PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT ON DATABASE main_db TO sess_u;
      GRANT USAGE ON SCHEMA public TO sess_u;
      GRANT sess_r TO sess_u;
      ALTER ROLE sess_u SET role = sess_r;
      "#,
    )
    .await?;

    // The peer loads while the startup role is configured.
    let peer = Rc::new(
      engine
        .clone_core(&AnyDbConfig::default())
        .map_err(|e| e.to_string())?,
    );
    let peer_auth =
      PgTenantAuth::new(Rc::clone(&peer), 0, Some(TENANT)).map_err(|e| e.to_string())?;
    peer.mark_db_stale(tenant.tenant_id, db.db_id, 0, None);
    peer
      .ensure_db_loaded(tenant.tenant_id, db.db_id, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?;
    let before_id = login(&peer_auth, "sess_u", "main_db").await?;
    let mut before = EmbedSqlSession::new(Rc::clone(&peer), before_id.clone());
    assert_eq!(
      cell_str(&mut before, "SELECT current_user")
        .await?
        .as_deref(),
      Some("sess_r")
    );

    // Reset it, then force the peer through a cold reload of the same database.
    exec_all(&mut admin, "ALTER ROLE sess_u RESET role").await?;
    peer.mark_db_stale(tenant.tenant_id, db.db_id, 0, None);
    peer
      .ensure_db_loaded(tenant.tenant_id, db.db_id, TimeoutBudget::empty())
      .await
      .map_err(|e| e.to_string())?;
    assert!(
      peer
        .db_role_default_role(tenant.tenant_id, before_id.role_id, db.db_id)
        .is_none(),
      "a cold reload must not resurrect the reset startup role"
    );

    // The login role resumes and the user still logs in normally.
    let after_id = login(&peer_auth, "sess_u", "main_db").await?;
    let mut after = EmbedSqlSession::new(Rc::clone(&peer), after_id);
    assert_eq!(
      cell_str(&mut after, "SELECT current_user")
        .await?
        .as_deref(),
      Some("sess_u")
    );
    Ok(())
  })
}
