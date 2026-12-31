//! Fail-closed verification for `KvOpener::open_session` and `open_repl`.

use anydb_spi_type::DatabaseId;
mod support;

use std::rc::Rc;

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, PgOrgAuth};
use anydb_pg_proto::{ExecOutput, PgResult, SqlSessionSpi};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{EngineAuthSpi, EngineLoginReq, SessionIdentity, TenantPlaneSpi};
use anydb_spi_type::EngineId;
use hio::MockRuntime;
use hio_sync::AbortSource;

type TestResult = Result<(), String>;

fn sql<T>(out: PgResult<T>) -> Result<T, String> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))
}

async fn exec_all<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  session: &mut EmbedSqlSession<B, P>,
  batch: &str,
) -> Result<(), String> {
  let abort = AbortSource::new();
  let token = abort.token();
  let _ = sql(
    session
      .execute_simple(batch, TimeoutBudget::empty(), &token)
      .await,
  )?;
  Ok(())
}

async fn login<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  auth: &PgOrgAuth<B, P>,
  org: &str,
  role: &str,
  db: &str,
) -> Result<SessionIdentity, String> {
  let abort = AbortSource::new();
  let req = EngineLoginReq {
    engine_id: EngineId::PG,
    principal_name: role,
    database_name: db,
    tenant_hint: Some(org),
    sni_host: None,
    is_tls: false,
    default_tenant: Some(org),
  };
  auth
    .resolve_auth(&req, None, &abort.token())
    .await
    .map(|lookup| lookup.identity)
    .map_err(|err| format!("{err:?}"))
}

#[test]
fn opener_fails_closed_for_db_access_allow_connections_repl_and_deleted_entities() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let (engine, cluster) = support::engine_parts(&cfg).map_err(|e| e.to_string())?;
    let engine = Rc::new(engine);
    engine
      .seed(
        "rev07f3e3_open",
        "main_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|e| e.to_string())?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some("rev07f3e3_open"));
    let admin_id = login(&auth, "rev07f3e3_open", "admin", "main_db").await?;
    let mut admin = EmbedSqlSession::new(Rc::clone(&engine), admin_id.clone());

    exec_all(
      &mut admin,
      r#"
      CREATE DATABASE db_open;
      CREATE DATABASE db_closed;
      CREATE ROLE grp_conn NOLOGIN;
      CREATE ROLE user_plain LOGIN NOREPLICATION PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      CREATE ROLE user_repl LOGIN REPLICATION PASSWORD 'p' NOSUPERUSER NOCREATEDB NOCREATEROLE;
      GRANT CONNECT ON DATABASE main_db TO user_plain;
      GRANT CONNECT ON DATABASE db_open TO grp_conn;
      GRANT CONNECT ON DATABASE db_open TO user_repl;
      "#,
    )
    .await?;

    let opener = support::opener(Rc::clone(&engine), cluster);
    let base_open = login(&auth, "rev07f3e3_open", "admin", "db_open").await?;

    // Missing database access must be rejected even with a fabricated SessionIdentity.
    let user_plain_id = login(&auth, "rev07f3e3_open", "user_plain", "main_db").await?;
    let mut forged_no_db = SessionIdentity {
      principal_id: user_plain_id.principal_id,
      principal_name: user_plain_id.principal_name.clone(),
      is_superuser: false,
      can_replicate: false,
      ..base_open.clone()
    };
    let err = opener
      .open_session(&forged_no_db, false)
      .await
      .err()
      .ok_or("expected missing database access rejection")?;
    assert_eq!(err.sqlstate, "42501");

    // Granting CONNECT via group role inheritance unblocks `open_session`.
    exec_all(&mut admin, "GRANT grp_conn TO user_plain").await?;
    let mut inherited_sess = opener
      .open_session(&forged_no_db, false)
      .await
      .map_err(|d| format!("inherited access rejected: {} ({})", d.message, d.sqlstate))?;
    let abort = AbortSource::new();
    let out = sql(
      inherited_sess
        .execute_simple("SELECT 1", TimeoutBudget::empty(), &abort.token())
        .await,
    )?;
    assert!(matches!(out.last(), Some(ExecOutput::RowSet(_))));
    drop(inherited_sess);

    // Missing replication privilege rejects `open_repl`, while superuser / `REPLICATION` succeeds.
    forged_no_db.can_replicate = true;
    let repl_denied = opener
      .open_repl(&forged_no_db)
      .await
      .err()
      .ok_or("expected replication privilege rejection")?;
    assert_eq!(repl_denied.sqlstate, "42501");

    let repl_id = login(&auth, "rev07f3e3_open", "user_repl", "db_open").await?;
    opener
      .open_repl(&repl_id)
      .await
      .map_err(|d| format!("REPLICATION role rejected: {} ({})", d.message, d.sqlstate))?;
    opener
      .open_repl(&admin_id)
      .await
      .map_err(|d| format!("superuser repl rejected: {} ({})", d.message, d.sqlstate))?;

    // `allow_connections = false` fails closed even for superuser.
    exec_all(
      &mut admin,
      "ALTER DATABASE db_closed WITH ALLOW_CONNECTIONS false",
    )
    .await?;
    let db_closed_id = engine
      .probe()
      .dir
      .borrow()
      .database(OrgId::new(admin_id.tenant_id.get()), "db_closed")
      .ok_or("db_closed missing")?;
    let closed_admin = SessionIdentity {
      db_id: DatabaseId::new(db_closed_id.get()),
      db_name: Box::from("db_closed"),
      ..admin_id.clone()
    };
    let closed_err = opener
      .open_session(&closed_admin, false)
      .await
      .err()
      .ok_or("expected allow_connections=false rejection")?;
    assert_eq!(closed_err.sqlstate, "55000");

    // A deleted role must fail closed while its database still exists, so the
    // role lookup, not the database lookup, produces the diagnostic.
    exec_all(&mut admin, "DROP ROLE user_repl").await?;
    let deleted_role_err = opener
      .open_repl(&repl_id)
      .await
      .err()
      .ok_or("expected dropped role rejection")?;
    assert_eq!(deleted_role_err.sqlstate, "42704");

    exec_all(&mut admin, "DROP DATABASE db_open").await?;
    let deleted_db_err = opener
      .open_session(&forged_no_db, false)
      .await
      .err()
      .ok_or("expected dropped db rejection")?;
    assert_eq!(deleted_db_err.sqlstate, "3D000");

    Ok::<(), String>(())
  }))
}
