//! Read queries and administrative principal operations on `TenantPlane`.

use anydb_rel_sys::{
  GrantRow, GrantRowKey, PrincipalRow, PrincipalRowKey, ResourceRow, ResourceRowKey,
  TriggerErrorRecord, TriggerErrorRecordKey,
};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  RelKey, RelRow, RelScan, RelStaticTable, RelTable, RelTxn, RowBatch, RowRange, ShardKey,
};
use anydb_spi_tenant::AuthSession;
use anydb_spi_type::{Datum, IndexId, RowScratch, TenantId};

use crate::{
  error::{Error, Result},
  key::decode_row_bytes,
  model::{
    CAP_TENANT_ADMIN, PrincipalRecord, RESOURCE_PROVISIONING, RESOURCE_RETIRING, ResourceRecord,
  },
  plane::{SCAN_PAGE_LIMIT, TenantPlane, now_ms},
};

const IDX_PRINCIPAL_NAME: IndexId = IndexId::new(1);
const IDX_RESOURCE_NAME: IndexId = IndexId::new(1);

impl<S: KvStore + Clone> TenantPlane<S> {
  /// Loads one principal record along with its tenant-wide capability grant.
  pub async fn get_principal(&self, tenant_id: TenantId, principal_id: u64) -> Result<Option<PrincipalRecord>> {
    let txn = self.begin_rel(tenant_id, PrincipalRow::TABLE).await?;
    let Some(row) = PrincipalRow::get(&txn, &PrincipalRowKey { tenant_id: tenant_id.get(), principal_id }).await? else {
      txn.rollback().await?;
      return Ok(None);
    };
    let cap_mask = GrantRow::get(
      &txn,
      &GrantRowKey {
        tenant_id: tenant_id.get(),
        resource_id: 0,
        principal_id,
      },
    )
    .await?
    .map_or(0, |grant| grant.cap_mask);
    txn.rollback().await?;
    Ok(Some(PrincipalRecord::from_row(row, cap_mask)))
  }

  /// Loads one published logical resource record from `resource` (table 4).
  pub async fn get_resource(&self, tenant_id: TenantId, resource_id: u64) -> Result<Option<ResourceRecord>> {
    let txn = self.begin_rel(tenant_id, ResourceRow::TABLE).await?;
    let row = ResourceRow::get(&txn, &ResourceRowKey { tenant_id: tenant_id.get(), resource_id }).await?;
    txn.rollback().await?;
    let Some(row) = row else {
      return Ok(None);
    };
    if matches!(row.state, RESOURCE_PROVISIONING | RESOURCE_RETIRING) {
      return Ok(None);
    }
    let cred_id = self.resource_credential_id(tenant_id, resource_id).await?;
    Ok(Some(ResourceRecord::from_row(row, cred_id)))
  }

  /// Lists published logical resources belonging to `tenant_id`.
  pub async fn resources_of(&self, tenant_id: TenantId) -> Result<Vec<ResourceRecord>> {
    let txn = self.begin_rel(tenant_id, ResourceRow::TABLE).await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let range = RowRange::all_in_shard(shard, usize::MAX);
    let mut scan = txn.scan(ResourceRow::TABLE, &range).await?;
    let mut batch = RowBatch::new();
    let mut scratch = RowScratch::new();
    let mut row_li = Vec::new();
    while scan.next_batch(&mut batch, SCAN_PAGE_LIMIT).await? > 0 {
      for raw in batch.iter() {
        let row: ResourceRow = decode_row_bytes(raw.val, &mut scratch)?;
        if !matches!(row.state, RESOURCE_PROVISIONING | RESOURCE_RETIRING) {
          row_li.push(row);
        }
      }
    }
    txn.rollback().await?;
    let mut out = Vec::with_capacity(row_li.len());
    for row in row_li {
      let cred_id = self.resource_credential_id(tenant_id, row.resource_id).await?;
      out.push(ResourceRecord::from_row(row, cred_id));
    }
    Ok(out)
  }

  /// Loads one stored trigger error row from `trigger_error` (table 8).
  pub async fn get_trigger_error(&self, tenant_id: TenantId, error_id: u64) -> Result<Option<TriggerErrorRecord>> {
    let txn = self.begin_rel(tenant_id, TriggerErrorRecord::TABLE).await?;
    let row = TriggerErrorRecord::get(&txn, &TriggerErrorRecordKey { tenant_id: tenant_id.get(), error_id }).await?;
    txn.rollback().await?;
    Ok(row)
  }

  /// Looks up a resource by `(tenant_id, namespace, engine_id, name)` via unique index.
  pub async fn resource_by_name(
    &self,
    tenant_id: TenantId,
    namespace: &str,
    engine_id: u16,
    name: &str,
  ) -> Result<Option<ResourceRecord>> {
    let table = self.rel.table_handle(ResourceRow::TABLE)?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let ukey = table.index_key(
      &shard,
      IDX_RESOURCE_NAME,
      &[
        Datum::Uint8(tenant_id.get()),
        Datum::Text(namespace),
        Datum::Uint2(engine_id),
        Datum::Text(name),
      ],
    )?;
    let Some(handle) = self.rel.kv().get(ukey.as_slice(), None, None).await? else {
      return Ok(None);
    };
    let mut pk = ResourceRowKey::decode(&handle)?;
    pk.tenant_id = tenant_id.get();
    self.get_resource(tenant_id, pk.resource_id).await
  }

  /// Looks up a principal by `(tenant_id, name)` via unique index.
  pub async fn principal_by_name(&self, tenant_id: TenantId, name: &str) -> Result<Option<PrincipalRecord>> {
    let table = self.rel.table_handle(PrincipalRow::TABLE)?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let ukey = table.index_key(
      &shard,
      IDX_PRINCIPAL_NAME,
      &[Datum::Uint8(tenant_id.get()), Datum::Text(name)],
    )?;
    let Some(handle) = self.rel.kv().get(ukey.as_slice(), None, None).await? else {
      return Ok(None);
    };
    let mut pk = PrincipalRowKey::decode(&handle)?;
    pk.tenant_id = tenant_id.get();
    self.get_principal(tenant_id, pk.principal_id).await
  }

  /// Lists all principals of `tenant_id` along with their raw `kind` tag.
  async fn list_principals_with_kind(&self, tenant_id: TenantId) -> Result<Vec<(PrincipalRecord, u8)>> {
    let txn = self.begin_rel(tenant_id, PrincipalRow::TABLE).await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let range = RowRange::all_in_shard(shard, usize::MAX);
    let mut scan = txn.scan(PrincipalRow::TABLE, &range).await?;
    let mut batch = RowBatch::new();
    let mut scratch = RowScratch::new();
    let mut row_li = Vec::new();
    while scan.next_batch(&mut batch, SCAN_PAGE_LIMIT).await? > 0 {
      for raw in batch.iter() {
        let row: PrincipalRow = decode_row_bytes(raw.val, &mut scratch)?;
        row_li.push((row.principal_id, row.kind));
      }
    }
    txn.rollback().await?;
    let mut out = Vec::with_capacity(row_li.len());
    for (principal_id, kind) in row_li {
      if let Some(rec) = self.get_principal(tenant_id, principal_id).await? {
        out.push((rec, kind));
      }
    }
    Ok(out)
  }

  /// Disables one principal while refusing to disable the last active tenant admin.
  pub async fn disable_principal(&self, caller: &AuthSession, principal_id: u64) -> Result<PrincipalRecord> {
    if caller.cap_mask.raw() & CAP_TENANT_ADMIN == 0 {
      return Err(Error::PermissionDenied);
    }
    let Some(mut record) = self.get_principal(caller.tenant_id, principal_id).await? else {
      return Err(Error::NotFound);
    };
    if record.cap_mask & CAP_TENANT_ADMIN == CAP_TENANT_ADMIN && record.enabled {
      let all = self.list_principals_with_kind(caller.tenant_id).await?;
      let remaining = all
        .iter()
        .filter(|(other, kind)| {
          other.principal_id != principal_id
            && *kind == 0
            && other.enabled
            && (other.cap_mask & CAP_TENANT_ADMIN == CAP_TENANT_ADMIN)
        })
        .count();
      if remaining == 0 {
        return Err(Error::PermissionDenied);
      }
    }
    record.enabled = false;
    record.updated_ms = now_ms();
    let mut txn = self.begin_rel(caller.tenant_id, PrincipalRow::TABLE).await?;
    PrincipalRow::put(&mut txn, &record.to_row()).await?;
    txn.commit().await?;
    Ok(record)
  }
}
