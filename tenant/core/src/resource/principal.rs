//! Tenant-local principals, engine credentials, and resource capability grants.

use anydb_rel_sys::{
  CredentialRow, CredentialRowKey, GrantRow, GrantRowKey, PrincipalPgRow, PrincipalRow,
};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{IndexRange, RelIndex, RelKey, RelRow, RelStaticTable, RelTxn, ShardKey};
use anydb_spi_tenant::{AuthSession, CapMask};
use anydb_spi_type::{Datum, EngineId, IndexId, TenantId};
use anydb_store::try_encode_spi_key_col;

use crate::{
  error::{Error, Result},
  key::{ALLOC_CREDENTIAL, ALLOC_PRINCIPAL, insert_only},
  model::{CAP_TENANT_ADMIN, CredentialRecord, GrantRecord, PrincipalRecord},
  plane::{TenantPlane, now_ms},
};

const IDX_CRED_PRINCIPAL_ENGINE: IndexId = IndexId::new(1);

impl<S: KvStore + Clone> TenantPlane<S> {
  /// Creates one tenant-local principal identity.
  pub async fn create_principal(
    &self,
    caller: &AuthSession,
    name: &str,
    cap_mask: CapMask,
  ) -> Result<PrincipalRecord> {
    if name.trim().is_empty() {
      return Err(Error::InvalidRow("principal name cannot be empty"));
    }
    if caller.cap_mask.raw() & CAP_TENANT_ADMIN == 0 {
      return Err(Error::PermissionDenied);
    }
    let principal_id = self.alloc_global_u8(ALLOC_PRINCIPAL).await?;
    let ts = now_ms();
    let record = PrincipalRecord {
      principal_id,
      tenant_id: caller.tenant_id.get(),
      name: name.to_owned(),
      cap_mask: cap_mask.raw(),
      enabled: true,
      created_ms: ts,
      updated_ms: ts,
    };
    let mut txn = self
      .begin_rel(caller.tenant_id, PrincipalRow::TABLE)
      .await?;
    insert_only(&mut txn, &record.to_row()).await?;
    insert_only(
      &mut txn,
      &GrantRow {
        tenant_id: caller.tenant_id.get(),
        resource_id: 0,
        principal_id,
        cap_mask: cap_mask.raw(),
        grantor_id: caller.principal_id.get(),
        created_ms: ts,
        expires_ms: None,
      },
    )
    .await?;
    insert_only(
      &mut txn,
      &PrincipalPgRow {
        principal_id,
        tenant_id: caller.tenant_id.get(),
        pg_oid: u32::try_from(principal_id).unwrap_or(u32::MAX),
        can_login: true,
        superuser: cap_mask.raw() == u64::MAX,
        can_create_db: cap_mask.raw() & CAP_TENANT_ADMIN != 0,
        can_create_role: cap_mask.raw() & CAP_TENANT_ADMIN != 0,
        bypass_rls: cap_mask.raw() == u64::MAX,
        can_replicate: false,
        conn_limit: -1,
        valid_until_us: None,
      },
    )
    .await?;
    txn.commit().await?;
    Ok(record)
  }

  /// Binds one engine-specific credential to an existing principal.
  pub async fn bind_credential(
    &self,
    caller: &AuthSession,
    principal_id: u64,
    engine_id: EngineId,
    kind: u8,
    secret: &[u8],
  ) -> Result<CredentialRecord> {
    if caller.cap_mask.raw() & CAP_TENANT_ADMIN == 0 {
      return Err(Error::PermissionDenied);
    }
    let cred_key = match self.get_principal(caller.tenant_id, principal_id).await? {
      Some(principal) => principal.name,
      None if caller.principal_id.get() == principal_id => format!("p{principal_id}"),
      None => return Err(Error::NotFound),
    };
    let credential_id = self.alloc_global_u8(ALLOC_CREDENTIAL).await?;
    let record = CredentialRecord {
      credential_id,
      tenant_id: caller.tenant_id.get(),
      principal_id,
      engine_id: engine_id.get(),
      kind,
      secret: secret.to_vec(),
      enabled: true,
      created_ms: now_ms(),
    };
    let mut txn = self
      .begin_rel(caller.tenant_id, CredentialRow::TABLE)
      .await?;
    insert_only(&mut txn, &record.to_row(cred_key)).await?;
    txn.commit().await?;
    Ok(record)
  }

  /// Grants capabilities on one resource to one principal inside the same tenant.
  pub async fn create_grant(
    &self,
    caller: &AuthSession,
    resource_id: u64,
    principal_id: u64,
    cap_mask: CapMask,
  ) -> Result<GrantRecord> {
    if caller.cap_mask.raw() & CAP_TENANT_ADMIN == 0 {
      return Err(Error::PermissionDenied);
    }
    if self
      .get_resource(caller.tenant_id, resource_id)
      .await?
      .is_none()
    {
      return Err(Error::NotFound);
    }
    if self
      .get_principal(caller.tenant_id, principal_id)
      .await?
      .is_none()
    {
      return Err(Error::NotFound);
    }
    let ts = now_ms();
    let row = GrantRow {
      tenant_id: caller.tenant_id.get(),
      resource_id,
      principal_id,
      cap_mask: cap_mask.raw(),
      grantor_id: caller.principal_id.get(),
      created_ms: ts,
      expires_ms: None,
    };
    let mut txn = self.begin_rel(caller.tenant_id, GrantRow::TABLE).await?;
    GrantRow::put(&mut txn, &row).await?;
    txn.commit().await?;
    Ok(GrantRecord::from_row(row))
  }

  /// Reads one explicit grant row.
  pub async fn get_grant(
    &self,
    tenant_id: TenantId,
    resource_id: u64,
    principal_id: u64,
  ) -> Result<Option<GrantRecord>> {
    let txn = self.begin_rel(tenant_id, GrantRow::TABLE).await?;
    let row = GrantRow::get(
      &txn,
      &GrantRowKey {
        tenant_id: tenant_id.get(),
        resource_id,
        principal_id,
      },
    )
    .await?;
    txn.rollback().await?;
    Ok(row.map(GrantRecord::from_row))
  }

  /// Lists credentials owned by `(tenant_id, principal_id, engine_id)` via secondary index.
  pub async fn credentials_of(
    &self,
    tenant_id: TenantId,
    principal_id: u64,
    engine_id: EngineId,
  ) -> Result<Vec<CredentialRecord>> {
    let txn = self.begin_rel(tenant_id, CredentialRow::TABLE).await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let mut start = Vec::new();
    try_encode_spi_key_col(
      &[
        Datum::Uint8(tenant_id.get()),
        Datum::Uint8(principal_id),
        Datum::Uint2(engine_id.get()),
      ],
      &mut start,
    )?;
    let end =
      ordkey::prefix_end(&start).ok_or(Error::InvalidRow("unbounded credential index range"))?;
    let handle_li = RelIndex::range(
      &self.rel,
      &txn,
      CredentialRow::TABLE,
      IDX_CRED_PRINCIPAL_ENGINE,
      &IndexRange {
        shard,
        start,
        end,
        reverse: false,
        limit: 1024,
      },
    )
    .await?;
    let mut out = Vec::with_capacity(handle_li.len());
    for handle in handle_li {
      let mut pk = CredentialRowKey::decode(handle.as_slice())?;
      pk.tenant_id = tenant_id.get();
      if let Some(row) = CredentialRow::get(&txn, &pk).await? {
        out.push(CredentialRecord::from_row(row));
      }
    }
    txn.rollback().await?;
    Ok(out)
  }
}
