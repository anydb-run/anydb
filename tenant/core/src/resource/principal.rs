//! Tenant-local principals, engine credentials, and resource capability grants.

use anydb_rel_sys::{
  CredentialRow, CredentialRowKey, GrantRow, PrincipalPgRow, PrincipalRow, PrincipalRowKey,
  ResourceRow, ResourceRowKey, TenantRow, TenantRowKey,
};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  IndexRange, RelIndex, RelKey, RelResult, RelRow, RelStaticTable, RelTxn, ShardKey,
  try_encode_spi_key_col,
};
use anydb_spi_tenant::{AuthSession, CapMask};
use anydb_spi_type::{Datum, EngineId, IndexId, PrincipalId, TenantId};
use anydb_store::KvRelTxn;

use crate::{
  error::{Error, Result},
  key::{AllocCategory, insert_only},
  model::{
    CAP_TENANT_ADMIN, CredentialRecord, GrantRecord, PrincipalRecord, RESOURCE_ACTIVE,
    is_grant_active,
  },
  plane::{TenantPlane, now_ms},
};

const IDX_CRED_PRINCIPAL_ENGINE: IndexId = IndexId::new(1);
const IDX_CRED_ENGINE_KEY: IndexId = IndexId::new(2);

impl<S: KvStore + Clone> TenantPlane<S> {
  /// Inserts a new grant without overwriting an existing ID or scope.
  pub async fn insert_grant(txn: &mut KvRelTxn<S>, row: &GrantRow) -> Result<()> {
    Ok(anydb_rel_sys::insert_grant(txn, row).await?)
  }

  /// Returns the local issuer, if the caller has a database identity in this tenant.
  pub async fn grantor_id(
    txn: &KvRelTxn<S>,
    tenant_id: u64,
    issuer: Option<PrincipalId>,
  ) -> RelResult<Option<u64>> {
    let Some(issuer) = issuer else {
      return Ok(None);
    };
    Ok(
      PrincipalRow::get(
        txn,
        &PrincipalRowKey {
          tenant_id,
          principal_id: issuer.get(),
        },
      )
      .await?
      .map(|row| row.principal_id),
    )
  }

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
    let mut txn = self
      .begin_rel(caller.tenant_id, PrincipalRow::TABLE)
      .await?;
    TenantRow::get(
      &txn,
      &TenantRowKey {
        tenant_id: caller.tenant_id.get(),
      },
    )
    .await?
    .ok_or(Error::NotFound)?;
    let grantor_id = Self::grantor_id(
      &txn,
      caller.tenant_id.get(),
      (!caller.is_system).then_some(caller.principal_id),
    )
    .await?;
    let principal_id = self.next_global_id(AllocCategory::Principal).await?;
    let grant_id = self.next_global_id(AllocCategory::Grant).await?;
    let pg_oid = self.next_principal_pg_oid(caller.tenant_id).await?;
    let ts = now_ms();
    let row = PrincipalRow {
      principal_id,
      tenant_id: caller.tenant_id.get(),
      name: name.to_owned(),
      kind: 0,
      disabled: false,
      frozen: false,
      created_ms: ts,
      updated_ms: ts,
    };
    insert_only(&mut txn, &row).await?;
    Self::insert_grant(
      &mut txn,
      &GrantRow {
        grant_id,
        tenant_id: caller.tenant_id.get(),
        resource_id: None,
        principal_id,
        cap_mask: cap_mask.raw(),
        grantor_id,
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
        pg_oid,
        can_login: true,
        inherit: true,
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
    Ok(PrincipalRecord::from_row(row, cap_mask.raw()))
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
    let mut txn = self
      .begin_rel(caller.tenant_id, CredentialRow::TABLE)
      .await?;
    let cred_key = PrincipalRow::get(
      &txn,
      &PrincipalRowKey {
        tenant_id: caller.tenant_id.get(),
        principal_id,
      },
    )
    .await?
    .ok_or(Error::NotFound)?
    .name;
    let credential_id = self.next_global_id(AllocCategory::Credential).await?;
    let row = CredentialRow {
      credential_id,
      tenant_id: caller.tenant_id.get(),
      principal_id,
      engine_id: engine_id.get(),
      kind,
      cred_key,
      verifier: secret.to_vec(),
      created_ms: now_ms(),
      expires_ms: None,
      last_used_ms: None,
      disabled: false,
    };
    insert_only(&mut txn, &row).await?;
    txn.commit().await?;
    Ok(CredentialRecord::from_row(row))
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
    if resource_id == 0 {
      return Err(Error::InvalidRow("zero grant resource id"));
    }
    let mut txn = self.begin_rel(caller.tenant_id, GrantRow::TABLE).await?;
    let tenant_id = caller.tenant_id.get();
    ResourceRow::get(
      &txn,
      &ResourceRowKey {
        tenant_id,
        resource_id,
      },
    )
    .await?
    .filter(|row| row.state == RESOURCE_ACTIVE)
    .ok_or(Error::NotFound)?;
    PrincipalRow::get(
      &txn,
      &PrincipalRowKey {
        tenant_id,
        principal_id,
      },
    )
    .await?
    .ok_or(Error::NotFound)?;
    let resource_id = Some(resource_id);
    let existing = GrantRow::lookup(&txn, tenant_id, resource_id, principal_id).await?;
    let grantor_id = Self::grantor_id(
      &txn,
      tenant_id,
      (!caller.is_system).then_some(caller.principal_id),
    )
    .await?;
    let row = if let Some(mut row) = existing {
      row.cap_mask = cap_mask.raw();
      row.grantor_id = grantor_id;
      GrantRow::put(&mut txn, &row).await?;
      row
    } else {
      let row = GrantRow {
        grant_id: self.next_global_id(AllocCategory::Grant).await?,
        tenant_id,
        resource_id,
        principal_id,
        cap_mask: cap_mask.raw(),
        grantor_id,
        created_ms: now_ms(),
        expires_ms: None,
      };
      Self::insert_grant(&mut txn, &row).await?;
      row
    };
    txn.commit().await?;
    Ok(GrantRecord::from_row(row))
  }

  /// Reads one grant. Pass `None` for tenant-wide capabilities.
  pub async fn get_grant(
    &self,
    tenant_id: TenantId,
    resource_id: Option<u64>,
    principal_id: u64,
  ) -> Result<Option<GrantRecord>> {
    if resource_id == Some(0) {
      return Err(Error::InvalidRow("zero grant resource id"));
    }
    let txn = self.begin_rel(tenant_id, GrantRow::TABLE).await?;
    let row = GrantRow::lookup(&txn, tenant_id.get(), resource_id, principal_id).await?;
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

  async fn lookup_credential_in_txn(
    txn: &KvRelTxn<S>,
    tenant_id: TenantId,
    engine_id: EngineId,
    cred_key: &str,
  ) -> Result<Option<CredentialRow>> {
    let shard = ShardKey::from_u64(tenant_id.get());
    let mut start = Vec::new();
    try_encode_spi_key_col(
      &[
        Datum::Uint8(tenant_id.get()),
        Datum::Uint2(engine_id.get()),
        Datum::Text(cred_key),
      ],
      &mut start,
    )?;
    let Some(end) = ordkey::prefix_end(&start) else {
      return Err(Error::InvalidRow("unbounded credential index range"));
    };
    let handle_li = RelIndex::range(
      txn,
      CredentialRow::TABLE,
      IDX_CRED_ENGINE_KEY,
      &IndexRange {
        shard,
        start,
        end,
        reverse: false,
        limit: 16,
      },
    )
    .await?;
    for handle in handle_li {
      let mut pk = CredentialRowKey::decode(handle.as_slice())?;
      pk.tenant_id = tenant_id.get();
      if let Some(row) = CredentialRow::get(txn, &pk).await?
        && row.engine_id == engine_id.get()
        && row.cred_key == cred_key
      {
        return Ok(Some(row));
      }
    }
    Ok(None)
  }

  /// Persists one protocol credential row under its owning tenant.
  pub async fn save_credential(&self, record: &CredentialRecord, cred_key: &str) -> Result<()> {
    let tenant_id =
      TenantId::new(record.tenant_id).ok_or(Error::InvalidRow("zero tenant id in credential"))?;
    if record.credential_id == 0 {
      return Err(Error::InvalidRow("zero credential id"));
    }
    let mut txn = self.begin_rel(tenant_id, CredentialRow::TABLE).await?;
    CredentialRow::put(&mut txn, &record.to_row(cred_key.to_owned())).await?;
    txn.commit().await?;
    Ok(())
  }

  /// Looks up one credential by `(tenant_id, engine_id, cred_key)`.
  pub async fn credential_by_key(
    &self,
    tenant_id: TenantId,
    engine_id: EngineId,
    cred_key: &str,
  ) -> Result<Option<CredentialRecord>> {
    let txn = self.begin_rel(tenant_id, CredentialRow::TABLE).await?;
    let row = Self::lookup_credential_in_txn(&txn, tenant_id, engine_id, cred_key).await?;
    txn.rollback().await?;
    Ok(row.map(CredentialRecord::from_row))
  }

  /// Reads one credential scoped to `(tenant_id, credential_id)`.
  ///
  /// Cross-tenant references, disabled rows, and expired rows are rejected as absent.
  pub async fn credential_by_id(
    &self,
    tenant_id: TenantId,
    credential_id: u64,
  ) -> Result<Option<CredentialRecord>> {
    if credential_id == 0 {
      return Err(Error::InvalidRow("zero credential id"));
    }
    let txn = self.begin_rel(tenant_id, CredentialRow::TABLE).await?;
    let row = CredentialRow::get(
      &txn,
      &CredentialRowKey {
        tenant_id: tenant_id.get(),
        credential_id,
      },
    )
    .await?;
    txn.rollback().await?;
    let Some(row) = row else {
      return Ok(None);
    };
    if row.tenant_id != tenant_id.get()
      || row.disabled
      || !is_grant_active(row.expires_ms, now_ms())
    {
      return Ok(None);
    }
    Ok(Some(CredentialRecord::from_row(row)))
  }

  /// Disables the credential matching `(tenant_id, engine_id, cred_key)`.
  pub async fn revoke_credential(
    &self,
    tenant_id: TenantId,
    engine_id: EngineId,
    cred_key: &str,
  ) -> Result<bool> {
    let mut txn = self.begin_rel(tenant_id, CredentialRow::TABLE).await?;
    let Some(mut row) =
      Self::lookup_credential_in_txn(&txn, tenant_id, engine_id, cred_key).await?
    else {
      txn.rollback().await?;
      return Ok(false);
    };
    row.disabled = true;
    CredentialRow::put(&mut txn, &row).await?;
    txn.commit().await?;
    Ok(true)
  }
}
