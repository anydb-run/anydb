//! Dropping a PostgreSQL role keeps credentials bound to other engines.

use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, PgOrgAuth};
use anydb_pg_proto::SqlSessionSpi;
use anydb_spi_tenant::{
  AuthSession, CAP_TENANT_ADMIN, CapMask, EngineAuthSpi, EngineLoginReq, SessionIdentity,
};
use anydb_spi_type::{EngineId, PrincipalId, TenantId};
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::mock_engine;

#[path = "pg_tenant_support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn diag(error: Box<anydb_base::PgDiag>) -> String {
  format!("{} ({})", error.message, error.sqlstate)
}

async fn login_id(
  auth: &PgOrgAuth<ScopedMemKvStore, support::TestPlane>,
  org: &str,
  role: &str,
  db: &str,
) -> Result<SessionIdentity, Box<dyn error::Error>> {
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
    .map_err(|err| format!("login failed: {err}").into())
}

async fn run_ok(
  session: &mut EmbedSqlSession<ScopedMemKvStore, support::TestPlane>,
  sql: &str,
) -> Result<(), String> {
  let abort = AbortSource::new();
  session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map(|_| ())
    .map_err(diag)
}

#[test]
fn r7t2_drop_pg_role_keeps_other_engine_login() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg)?);
    let org_name = "t_r7t2_drop";
    let (org, ..) = engine
      .seed(org_name, "main_db", "postgres", TimeoutCeiling::default())
      .await?;
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some(org_name));
    let mut admin = EmbedSqlSession::new(
      Rc::clone(&engine),
      login_id(&auth, org_name, "postgres", "main_db").await?,
    );
    run_ok(
      &mut admin,
      "CREATE ROLE shared_u LOGIN PASSWORD 'p' NOSUPERUSER;",
    )
    .await?;
    let pg_role = engine
      .get_role_by_name(
        OrgId::new(org.tenant_id),
        "shared_u",
        TimeoutBudget::empty(),
      )
      .await?
      .ok_or("missing pg role")?;
    let tenant_id = TenantId::new(org.tenant_id).ok_or("zero tenant")?;
    let caller = AuthSession {
      tenant_id,
      principal_id: PrincipalId::new(pg_role.role_id.get()).ok_or("zero role")?,
      engine_id: EngineId::PG,
      cap_mask: CapMask::from_raw(CAP_TENANT_ADMIN),
      trigger_ctx: Default::default(),
      is_system: false,
    };
    engine
      .tenant_plane()
      .bind_credential(
        &caller,
        pg_role.role_id.get(),
        EngineId::VALKEY,
        1,
        b"vk-secret",
      )
      .await?;
    run_ok(&mut admin, "DROP ROLE shared_u;").await?;
    assert!(
      engine
        .get_role(
          OrgId::new(org.tenant_id),
          pg_role.role_id,
          TimeoutBudget::empty()
        )
        .await?
        .is_none()
    );
    let kept_li = engine
      .tenant_plane()
      .credentials_of(tenant_id, pg_role.role_id.get(), EngineId::VALKEY)
      .await?;
    assert!(
      kept_li
        .iter()
        .any(|cred| cred.engine_id == EngineId::VALKEY.get()),
      "other engine credential was deleted"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
