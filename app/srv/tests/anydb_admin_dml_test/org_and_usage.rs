use anydb_pg_engine::PgOrgAuth;
use anydb_rel_sys::{PrincipalRow, PrincipalRowKey};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::{EngineAuthSpi as _, EngineLoginReq};
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};

use super::*;

async fn set_principal_frozen(
  engine: &Rc<support::MockEngine>,
  tenant_id: u64,
  principal_id: u64,
  frozen: bool,
) -> TestResult {
  let tid = TenantId::new(tenant_id).ok_or("zero tenant id")?;
  let mut txn = engine
    .rel_catalog()
    .begin(
      tid,
      DatabaseId::new(0),
      SchemaId::new(0),
      PrincipalRow::TABLE,
    )
    .await?;
  let key = PrincipalRowKey {
    tenant_id,
    principal_id,
  };
  let mut row = PrincipalRow::get(&txn, &key)
    .await?
    .ok_or("missing principal row")?;
  row.frozen = frozen;
  PrincipalRow::put(&mut txn, &row).await?;
  txn.commit().await?;
  Ok(())
}

#[test]
fn r14_principal_freeze_and_cross_tenant_write_isolation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let (engine, _pg_client) = admin_provision_engine(&cluster)?;
    let (org_a, db_a, role_a) = engine
      .seed("org_iso_a", "db_a", "alice", TimeoutCeiling::default())
      .await?;
    let (org_b, _db_b, role_b) = engine
      .seed("org_iso_b", "db_b", "bob", TimeoutCeiling::default())
      .await?;

    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a.clone(), db_a, role_a.clone()).expect("auth lookup requires non-zero tenant and role ids").identity,
    );

    // Tenant A cannot insert or update rows targeting Tenant B (`42501`).
    expect_denied(
      &mut sess_a,
      &format!(
        "INSERT INTO anydb.db_user (db_user_id, tenant_id, name, kind, disabled, frozen, created_ms, updated_ms) \
         VALUES (9101, {}, 'intruder', 0, false, false, 1, 1)",
        org_b.tenant_id
      ),
    )
    .await?;

    let _ = role_b;
    // Direct updates to system principals are rejected by the write policy.
    expect_denied(
      &mut sess_a,
      &format!(
        "UPDATE anydb.db_user SET frozen = true WHERE db_user_id = {}",
        role_a.role_id.get()
      ),
    )
    .await?;

    // Freezing a principal through the internal RelCatalog invalidates auth.
    set_principal_frozen(&engine, org_a.tenant_id, role_a.role_id.get(), true).await?;
    engine.invalidate_org_cache(OrgId::new(org_a.tenant_id));

    let auth = PgOrgAuth::new(Rc::clone(&engine), Some(org_a.name.as_str()));
    let req = EngineLoginReq {
      engine_id: EngineId::PG,
      principal_name: "alice",
      database_name: "db_a",
      tenant_hint: Some(org_a.name.as_str()),
      sni_host: None,
      is_tls: false,
      default_tenant: Some(org_a.name.as_str()),
    };
    let abort = AbortSource::new();
    assert!(
      auth.resolve_auth(&req, None, &abort.token()).await.is_err(),
      "frozen principal must fail login"
    );

    set_principal_frozen(&engine, org_a.tenant_id, role_a.role_id.get(), false).await?;
    engine.invalidate_org_cache(OrgId::new(org_a.tenant_id));
    assert!(
      auth.resolve_auth(&req, None, &abort.token()).await.is_ok(),
      "unfrozen principal must log in again"
    );
    Ok(())
  }))
}
