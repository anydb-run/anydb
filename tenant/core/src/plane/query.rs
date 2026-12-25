//! Read queries and administrative principal operations on `TenantPlane`.

use anydb_rel_sys::{
  GlobalNameRow, GlobalNameRowKey, GrantRow, GrantRowKey, PrincipalRow, PrincipalRowKey,
  ResourceRow, ResourceRowKey, TenantRow, TenantRowKey, TriggerErrorRecord, TriggerErrorRecordKey,
};
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_rel::{
  RelErr, RelKey, RelRow, RelScan, RelStaticTable, RelTable, RelTxn, RowBatch, RowRange, ShardKey,
};
use anydb_spi_tenant::AuthSession;
use anydb_spi_type::{Datum, IndexId, RowScratch, TenantId};

use crate::{
  error::{Error, Result},
  key::decode_row_bytes,
  model::{CAP_TENANT_ADMIN, PrincipalRecord, RESOURCE_ACTIVE, ResourceRecord},
  plane::{SCAN_PAGE_LIMIT, TenantPlane, now_ms},
  resource::GLOBAL_NAME_KIND_RES_CRED,
};

const IDX_PRINCIPAL_NAME: IndexId = IndexId::new(1);
const IDX_RESOURCE_NAME: IndexId = IndexId::new(1);

impl<S: KvStore + Clone> TenantPlane<S> {
  /// Loads one principal record along with its tenant-wide capability grant.
  pub async fn get_principal(
    &self,
    tenant_id: TenantId,
    principal_id: u64,
  ) -> Result<Option<PrincipalRecord>> {
    let txn = self.begin_rel(tenant_id, PrincipalRow::TABLE).await?;
    let Some(row) = PrincipalRow::get(
      &txn,
      &PrincipalRowKey {
        tenant_id: tenant_id.get(),
        principal_id,
      },
    )
    .await?
    else {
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
  pub async fn get_resource(
    &self,
    tenant_id: TenantId,
    resource_id: u64,
  ) -> Result<Option<ResourceRecord>> {
    let txn = self.begin_rel(tenant_id, ResourceRow::TABLE).await?;
    let row = ResourceRow::get(
      &txn,
      &ResourceRowKey {
        tenant_id: tenant_id.get(),
        resource_id,
      },
    )
    .await?;
    txn.rollback().await?;
    let Some(row) = row else {
      return Ok(None);
    };
    if row.state != RESOURCE_ACTIVE {
      return Ok(None);
    }
    let cred_id = self.resource_credential_id(tenant_id, resource_id).await?;
    Ok(Some(ResourceRecord::from_row(row, cred_id)))
  }

  /// Lists published logical resources belonging to `tenant_id`.
  pub async fn resources_of(&self, tenant_id: TenantId) -> Result<Vec<ResourceRecord>> {
    let mut start = Vec::new();
    let mut row_li = Vec::new();
    loop {
      let (rows, next_start) = self.scan_resource_page(tenant_id, &start).await?;
      for row in rows {
        if row.state == RESOURCE_ACTIVE {
          row_li.push(row);
        }
      }
      let Some(next) = next_start else {
        break;
      };
      start = next;
    }
    if row_li.is_empty() {
      return Ok(Vec::new());
    }
    // Resolve credential bindings inside one global_name read transaction instead of N+1 txns.
    let gtxn = self.begin_rel(TenantId::ROOT, GlobalNameRow::TABLE).await?;
    let mut out = Vec::with_capacity(row_li.len());
    for row in row_li {
      let cred_id = GlobalNameRow::get(
        &gtxn,
        &GlobalNameRowKey {
          kind: GLOBAL_NAME_KIND_RES_CRED,
          engine_id: 0,
          name: format!("{}:{}", tenant_id.get(), row.resource_id),
        },
      )
      .await?
      .map(|name_row| name_row.subject_id);
      out.push(ResourceRecord::from_row(row, cred_id));
    }
    gtxn.rollback().await?;
    Ok(out)
  }

  /// Loads one stored trigger error row from `trigger_error` (table 8).
  pub async fn get_trigger_error(
    &self,
    tenant_id: TenantId,
    error_id: u64,
  ) -> Result<Option<TriggerErrorRecord>> {
    let txn = self.begin_rel(tenant_id, TriggerErrorRecord::TABLE).await?;
    let row = TriggerErrorRecord::get(
      &txn,
      &TriggerErrorRecordKey {
        tenant_id: tenant_id.get(),
        error_id,
      },
    )
    .await?;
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
  pub async fn principal_by_name(
    &self,
    tenant_id: TenantId,
    name: &str,
  ) -> Result<Option<PrincipalRecord>> {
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

  /// Disables one principal while refusing to disable the last active tenant admin.
  pub async fn disable_principal(
    &self,
    caller: &AuthSession,
    principal_id: u64,
  ) -> Result<PrincipalRecord> {
    if caller.cap_mask.raw() & CAP_TENANT_ADMIN == 0 {
      return Err(Error::PermissionDenied);
    }
    let mut txn = self
      .begin_rel(caller.tenant_id, PrincipalRow::TABLE)
      .await?;
    let Some(row) = PrincipalRow::get(
      &txn,
      &PrincipalRowKey {
        tenant_id: caller.tenant_id.get(),
        principal_id,
      },
    )
    .await?
    else {
      txn.rollback().await?;
      return Err(Error::NotFound);
    };
    let cap_mask = GrantRow::get(
      &txn,
      &GrantRowKey {
        tenant_id: caller.tenant_id.get(),
        resource_id: 0,
        principal_id,
      },
    )
    .await?
    .map_or(0, |grant| grant.cap_mask);
    let mut record = PrincipalRecord::from_row(row, cap_mask);
    if record.cap_mask & CAP_TENANT_ADMIN == CAP_TENANT_ADMIN && record.enabled {
      let shard = ShardKey::from_u64(caller.tenant_id.get());
      let mut start = Vec::new();
      let mut batch = RowBatch::new();
      let mut scratch = RowScratch::new();
      let mut has_other_admin = false;
      loop {
        let range = RowRange::forward(shard.clone(), start.clone(), Vec::new(), SCAN_PAGE_LIMIT);
        let mut scan = txn.scan(PrincipalRow::TABLE, &range).await?;
        let mut page_cnt = 0usize;
        let mut last_principal_id = 0u64;
        while page_cnt < SCAN_PAGE_LIMIT
          && scan
            .next_batch(&mut batch, SCAN_PAGE_LIMIT - page_cnt)
            .await?
            > 0
        {
          for raw in batch.iter() {
            page_cnt = page_cnt.saturating_add(1);
            let other: PrincipalRow = decode_row_bytes(raw.val, &mut scratch)?;
            last_principal_id = other.principal_id;
            if other.principal_id != principal_id && other.kind == 0 && !other.disabled {
              let other_cap = GrantRow::get(
                &txn,
                &GrantRowKey {
                  tenant_id: caller.tenant_id.get(),
                  resource_id: 0,
                  principal_id: other.principal_id,
                },
              )
              .await?
              .map_or(0, |grant| grant.cap_mask);
              if other_cap & CAP_TENANT_ADMIN == CAP_TENANT_ADMIN {
                has_other_admin = true;
                break;
              }
            }
          }
          if has_other_admin {
            break;
          }
        }
        drop(scan);
        if has_other_admin || page_cnt < SCAN_PAGE_LIMIT {
          break;
        }
        let Some(next_id) = last_principal_id.checked_add(1) else {
          break;
        };
        start = PrincipalRowKey {
          tenant_id: caller.tenant_id.get(),
          principal_id: next_id,
        }
        .to_handle()
        .into_vec();
      }
      if !has_other_admin {
        txn.rollback().await?;
        return Err(Error::PermissionDenied);
      }
      // Serialize concurrent admin disables on the colocated tenant row under Snapshot Isolation.
      if let Some(mut tenant_row) = TenantRow::get(
        &txn,
        &TenantRowKey {
          tenant_id: caller.tenant_id.get(),
        },
      )
      .await?
      {
        tenant_row.epoch = tenant_row.epoch.saturating_add(1);
        tenant_row.updated_ms = now_ms();
        TenantRow::put(&mut txn, &tenant_row).await?;
      }
    }
    record.enabled = false;
    record.updated_ms = now_ms();
    PrincipalRow::put(&mut txn, &record.to_row()).await?;
    match txn.commit().await {
      Ok(_) => Ok(record),
      Err(RelErr::Kv(kv)) if matches!(*kv, KvErr::Conflict | KvErr::AlreadyExists) => {
        Err(Error::Conflict)
      }
      Err(err) => Err(Error::from(err)),
    }
  }
}
