use std::error::Error;

use anydb_base::crypto::sha256;
use anydb_mock_kv::MemKvStore;
use anydb_rel_sys::{ValkeyReplicaRow, ValkeyReplicaRowKey};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::{CapMask, TenantErr, TenantPlaneSpi, VALKEY_ALL, ValkeyOp};
use anydb_spi_type::{
  CredentialId, DatabaseId, EngineId, EngineMask, PrincipalId, SchemaId, TenantId,
};
use anydb_tenant::TenantPlane;

use crate::common::{block_on, session};

type TestResult = Result<(), Box<dyn Error>>;

async fn tenant_with_admin(
  plane: &TenantPlane<MemKvStore>,
  root: TenantId,
  name: &str,
) -> Result<(TenantId, PrincipalId), Box<dyn Error>> {
  let child = plane.create_tenant(root, root, name, None).await?;
  let tenant = TenantId::new(child.tenant_id).ok_or("missing tenant id")?;
  let sys = session(tenant, 1, EngineId::PG, CapMask::ALL);
  let admin = PrincipalId::new(
    plane
      .create_principal(&sys, &format!("{name}_admin"), CapMask::TENANT_ADMIN)
      .await?
      .principal_id,
  )
  .ok_or("missing principal id")?;
  Ok((tenant, admin))
}

fn credential_id(raw: u64) -> Result<CredentialId, Box<dyn Error>> {
  CredentialId::new(raw).ok_or_else(|| "zero credential id".into())
}

#[test]
fn valkey_replica_rejects_cross_tenant_credential_reference() -> TestResult {
  block_on(Box::pin(async {
    let plane = TenantPlane::new(MemKvStore::new())?;
    plane.bootstrap_root(EngineMask::ALL).await?;
    let root = TenantId::ROOT;
    let (tenant_a, admin_a) = tenant_with_admin(&plane, root, "vk14-a").await?;
    let (tenant_b, admin_b) = tenant_with_admin(&plane, root, "vk14-b").await?;
    plane
      .valkey_control(tenant_a, admin_a, ValkeyOp::Enable)
      .await?;
    plane
      .valkey_control(tenant_b, admin_b, ValkeyOp::Enable)
      .await?;
    let sys_a = session(tenant_a, 1, EngineId::PG, CapMask::ALL);
    let owner = plane
      .create_principal(&sys_a, "replica_owner", CapMask::EMPTY)
      .await?;
    let admin_session = session(tenant_a, admin_a.get(), EngineId::PG, CapMask::TENANT_ADMIN);
    let credential = plane
      .bind_credential(
        &admin_session,
        owner.principal_id,
        EngineId::VALKEY,
        1,
        b"cross-tenant-secret",
      )
      .await?;
    let cid = credential_id(credential.credential_id)?;
    assert!(
      plane
        .credential_by_id(tenant_b, credential.credential_id)
        .await?
        .is_none()
    );
    let op = ValkeyOp::ReplicaSet {
      host: "127.0.0.1".to_owned(),
      port: 6380,
      credential_id: Some(cid),
    };
    assert!(matches!(
      plane.valkey_control(tenant_b, admin_b, op.clone()).await,
      Err(TenantErr::PermissionDenied)
    ));
    plane.valkey_control(tenant_a, admin_a, op).await?;
    let Some((_, host, port, auth)) = plane.valkey_source_auth(tenant_a).await? else {
      return Err("missing replica source".into());
    };
    assert_eq!(host, "127.0.0.1");
    assert_eq!(port, 6380);
    let auth = auth.ok_or("missing replica auth")?;
    assert_eq!(auth.password, "cross-tenant-secret");
    assert_eq!(auth.user.as_deref(), Some("replica_owner"));
    TestResult::Ok(())
  }))
}

#[test]
fn valkey_replica_rejects_disabled_and_expired_credentials() -> TestResult {
  block_on(Box::pin(async {
    let plane = TenantPlane::new(MemKvStore::new())?;
    plane.bootstrap_root(EngineMask::ALL).await?;
    let root = TenantId::ROOT;
    let (tenant, admin) = tenant_with_admin(&plane, root, "vk14-expiry").await?;
    plane
      .valkey_control(tenant, admin, ValkeyOp::Enable)
      .await?;
    let sys = session(tenant, 1, EngineId::PG, CapMask::ALL);
    let admin_session = session(tenant, admin.get(), EngineId::PG, CapMask::TENANT_ADMIN);
    let disabled_owner = plane
      .create_principal(&sys, "disabled_owner", CapMask::EMPTY)
      .await?;
    let disabled = plane
      .bind_credential(
        &admin_session,
        disabled_owner.principal_id,
        EngineId::VALKEY,
        1,
        b"disabled-secret",
      )
      .await?;
    assert!(
      plane
        .revoke_credential(tenant, EngineId::VALKEY, "disabled_owner")
        .await?
    );
    assert!(
      plane
        .credential_by_id(tenant, disabled.credential_id)
        .await?
        .is_none()
    );
    let disabled_op = ValkeyOp::ReplicaSet {
      host: "127.0.0.1".to_owned(),
      port: 6380,
      credential_id: Some(credential_id(disabled.credential_id)?),
    };
    assert!(matches!(
      plane.valkey_control(tenant, admin, disabled_op).await,
      Err(TenantErr::PermissionDenied)
    ));

    let expired_owner = plane
      .create_principal(&sys, "expired_owner", CapMask::EMPTY)
      .await?;
    let mut expired = plane
      .bind_credential(
        &admin_session,
        expired_owner.principal_id,
        EngineId::VALKEY,
        1,
        b"expired-secret",
      )
      .await?;
    expired.expires_ms = Some(0);
    plane.save_credential(&expired, "expired_owner").await?;
    assert!(
      plane
        .credential_by_id(tenant, expired.credential_id)
        .await?
        .is_none()
    );
    let expired_op = ValkeyOp::ReplicaSet {
      host: "127.0.0.1".to_owned(),
      port: 6380,
      credential_id: Some(credential_id(expired.credential_id)?),
    };
    assert!(matches!(
      plane.valkey_control(tenant, admin, expired_op).await,
      Err(TenantErr::PermissionDenied)
    ));
    assert!(plane.valkey_source_auth(tenant).await?.is_none());
    TestResult::Ok(())
  }))
}

#[test]
fn valkey_replica_credential_never_leaks_secret_in_tables_debug_or_errors() -> TestResult {
  block_on(Box::pin(async {
    let plane = TenantPlane::new(MemKvStore::new())?;
    plane.bootstrap_root(EngineMask::ALL).await?;
    let root = TenantId::ROOT;
    let (tenant, admin) = tenant_with_admin(&plane, root, "vk14-redact").await?;
    let resource = plane
      .valkey_control(tenant, admin, ValkeyOp::Enable)
      .await?;
    let sys = session(tenant, 1, EngineId::PG, CapMask::ALL);
    let owner = plane
      .create_principal(&sys, "leak_owner", CapMask::EMPTY)
      .await?;
    let secret = "vk14-super-secret-password";
    let admin_session = session(tenant, admin.get(), EngineId::PG, CapMask::TENANT_ADMIN);
    let credential = plane
      .bind_credential(
        &admin_session,
        owner.principal_id,
        EngineId::VALKEY,
        1,
        secret.as_bytes(),
      )
      .await?;
    plane
      .valkey_control(
        tenant,
        admin,
        ValkeyOp::ReplicaSet {
          host: "127.0.0.1".to_owned(),
          port: 6380,
          credential_id: Some(credential_id(credential.credential_id)?),
        },
      )
      .await?;
    plane
      .valkey_control(
        tenant,
        admin,
        ValkeyOp::AclSet {
          principal: admin,
          db: 0,
          prefix: Vec::new(),
          mask: VALKEY_ALL,
        },
      )
      .await?;

    let auth = plane
      .valkey_replica_auth(tenant, credential.credential_id)
      .await?
      .ok_or("missing replica auth")?;
    assert_eq!(auth.password, secret);
    assert_eq!(auth.fingerprint(), sha256(secret.as_bytes()));
    let auth_debug = format!("{auth:?}");
    assert!(!auth_debug.contains(secret));
    assert!(auth_debug.contains("[redacted]"));
    let Some((_, _, _, source_auth)) = plane.valkey_source_auth(tenant).await? else {
      return Err("missing replica source".into());
    };
    assert_eq!(
      source_auth.map(|auth| auth.fingerprint()),
      Some(auth.fingerprint())
    );

    let txn = plane
      .rel()
      .begin(
        tenant,
        DatabaseId::new(0),
        SchemaId::new(0),
        ValkeyReplicaRow::TABLE,
      )
      .await?;
    let row = ValkeyReplicaRow::get(
      &txn,
      &ValkeyReplicaRowKey {
        tenant_id: tenant.get(),
        resource_id: resource.get(),
      },
    )
    .await?
    .ok_or("missing replica row")?;
    txn.rollback().await?;
    assert_eq!(row.credential_id, Some(credential.credential_id));
    let row_debug = format!("{row:?}");
    assert!(!row_debug.contains(secret));

    assert!(
      plane
        .revoke_credential(tenant, EngineId::VALKEY, "leak_owner")
        .await?
    );
    let err = match plane
      .valkey_control(
        tenant,
        admin,
        ValkeyOp::ReplicaSet {
          host: "127.0.0.1".to_owned(),
          port: 6381,
          credential_id: Some(credential_id(credential.credential_id)?),
        },
      )
      .await
    {
      Ok(_) => return Err("revoked credential must be rejected".into()),
      Err(err) => err,
    };
    assert!(matches!(err, TenantErr::PermissionDenied));
    assert!(!format!("{err}").contains(secret));
    assert!(
      plane
        .valkey_replica_auth(tenant, credential.credential_id)
        .await?
        .is_none()
    );
    TestResult::Ok(())
  }))
}
