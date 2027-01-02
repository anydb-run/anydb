//! Bounded interrupted-resource recovery sweeps (`IF110`).

use anydb_rel_sys::{GlobalNameRow, GlobalNameRowKey, ResourceRow, ResourceRowKey};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  RelIndex, RelKey, RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey,
};
use anydb_spi_tenant::{EngineChain, EngineHub, TenantErr};
use anydb_spi_type::{Datum, DeadlineMs, EngineId, IndexId, RowScratch, TenantId};
use hio_sync::AbortToken;

use super::{IncompleteResourceRef, RESOURCE_RECOVERY_PAGE_LIMIT, race_abort};
use crate::{
  GLOBAL_NAME_RESOURCE_ORG,
  error::{Error, Result},
  key::{GLOBAL_NAME_KIND_RES_ACTIVE, decode_row_buf, insert_only, resource_scoped_global_name},
  model::{ResourceRecord, ResourceState},
  plane::TenantPlane,
};

pub(super) async fn acquire_active_resource_lock<S: KvStore + Clone>(
  txn: &mut anydb_store::KvRelTxn<S>,
  tenant_id: TenantId,
  engine_id: EngineId,
  namespace: &str,
  name: &str,
  resource_id: u64,
) -> Result<()> {
  let lock = GlobalNameRow {
    kind: GLOBAL_NAME_KIND_RES_ACTIVE,
    engine_id: engine_id.get(),
    name: resource_scoped_global_name(tenant_id, namespace, name),
    tenant_id: tenant_id.get(),
    subject_id: resource_id,
  };
  insert_only(txn, &lock).await?;
  let shard = ShardKey::from_u64(tenant_id.get());
  let handle_li = RelIndex::lookup(
    txn,
    ResourceRow::TABLE,
    &shard,
    IndexId::new(1),
    &[
      Datum::Uint8(tenant_id.get()),
      Datum::Text(namespace),
      Datum::Uint2(engine_id.get()),
      Datum::Text(name),
    ],
  )
  .await?;
  for handle in handle_li {
    let mut pk = ResourceRowKey::decode(handle.as_slice())?;
    pk.tenant_id = tenant_id.get();
    if let Some(existing) = ResourceRow::get(txn, &pk).await?
      && matches!(
        ResourceState::from_u8(existing.state),
        Some(ResourceState::Active | ResourceState::Provisioning)
      )
    {
      return Err(Error::Conflict);
    }
  }
  Ok(())
}

pub(super) async fn release_active_resource_lock<S: KvStore + Clone>(
  txn: &mut anydb_store::KvRelTxn<S>,
  tenant_id: TenantId,
  row: &ResourceRow,
) -> Result<()> {
  let key = GlobalNameRowKey {
    kind: GLOBAL_NAME_KIND_RES_ACTIVE,
    engine_id: row.engine_id,
    name: resource_scoped_global_name(tenant_id, &row.namespace, &row.name),
  };
  if let Some(existing) = GlobalNameRow::get(txn, &key).await?
    && existing.subject_id == row.resource_id
  {
    GlobalNameRow::remove(txn, &key).await?;
  }
  Ok(())
}

impl<S: KvStore + Clone> TenantPlane<S> {
  // Only the admin request ticket may resume its installation. Engine configs
  // are user-defined, so check the trusted allocation directory instead.
  async fn admin_reservation(&self, tenant_id: TenantId, resource_id: u64) -> Result<bool> {
    let txn = self.begin_rel(TenantId::ROOT, GlobalNameRow::TABLE).await?;
    let key = GlobalNameRowKey {
      kind: GLOBAL_NAME_RESOURCE_ORG,
      engine_id: 0,
      name: format!("{resource_id:020}"),
    };
    let owner = GlobalNameRow::get(&txn, &key).await?;
    txn.rollback().await?;
    Ok(owner.is_some_and(|row| row.tenant_id == tenant_id.get() && row.subject_id == resource_id))
  }

  /// Recovers interrupted resource provisioning or retirement records for `tenant_id`
  /// in bounded `ResourceRowKey`-paginated batches.
  pub async fn recover_resources<H: EngineChain>(
    &self,
    hub: &EngineHub<H>,
    tenant_id: TenantId,
  ) -> Result<usize> {
    self.recover_resources_until(hub, tenant_id, || false).await
  }

  /// Recovers interrupted records until completion or `abort` cancellation (`IF110`).
  ///
  /// Returns `(recovered, deferred)`: rows retired in this sweep, and whether an incomplete row
  /// targets an engine this hub does not register, leaving it for a capable control plane to
  /// resume by its original identity.
  pub async fn recover_resources_with_abort<H: EngineChain>(
    &self,
    hub: &EngineHub<H>,
    tenant_id: TenantId,
    abort: &AbortToken,
  ) -> Result<(usize, bool)> {
    if abort.is_aborted() {
      return Err(Error::Spi(TenantErr::Cancelled));
    }
    self
      .recover_resources_inner(hub, tenant_id, || abort.is_aborted(), Some(abort))
      .await
  }

  /// Recovers interrupted records in bounded pages until `should_stop` requests handoff or exit.
  pub async fn recover_resources_until<H: EngineChain>(
    &self,
    hub: &EngineHub<H>,
    tenant_id: TenantId,
    should_stop: impl FnMut() -> bool,
  ) -> Result<usize> {
    let (recovered, deferred) = self
      .recover_resources_report_until(hub, tenant_id, should_stop)
      .await?;
    if deferred {
      return Err(Error::Spi(TenantErr::EngineNotRegistered));
    }
    Ok(recovered)
  }

  /// Recovers interrupted records in bounded pages, reporting `(recovered, deferred)` separately
  /// so partial progress survives when an incomplete row needs an unregistered engine adapter.
  pub async fn recover_resources_report_until<H: EngineChain>(
    &self,
    hub: &EngineHub<H>,
    tenant_id: TenantId,
    should_stop: impl FnMut() -> bool,
  ) -> Result<(usize, bool)> {
    self
      .recover_resources_inner(hub, tenant_id, should_stop, None)
      .await
  }

  /// Shared bounded recovery loop that cancels only read-only or pre-retire awaits.
  async fn recover_resources_inner<H: EngineChain>(
    &self,
    hub: &EngineHub<H>,
    tenant_id: TenantId,
    mut should_stop: impl FnMut() -> bool,
    abort: Option<&AbortToken>,
  ) -> Result<(usize, bool)> {
    let mut start = Vec::new();
    let mut recovered = 0usize;
    let mut deferred = false;
    loop {
      if should_stop() {
        return Err(Error::Spi(TenantErr::Cancelled));
      }
      let page = self.scan_resource_page(tenant_id, &start);
      let (rows, next_start) = match abort {
        Some(token) => race_abort(token, page)
          .await
          .ok_or(Error::Spi(TenantErr::Cancelled))??,
        None => page.await?,
      };
      if should_stop() {
        return Err(Error::Spi(TenantErr::Cancelled));
      }
      for row in rows {
        if should_stop() {
          return Err(Error::Spi(TenantErr::Cancelled));
        }
        if !matches!(
          ResourceState::from_u8(row.state),
          Some(ResourceState::Provisioning | ResourceState::Retiring)
        ) {
          continue;
        }
        if ResourceState::from_u8(row.state) == Some(ResourceState::Provisioning)
          && self.admin_reservation(tenant_id, row.resource_id).await?
        {
          continue;
        }
        // A storage-only owner must still recover later rows for its own engines.
        let engine = EngineId::new(row.engine_id);
        if !hub.is_registered(engine) {
          deferred = true;
          continue;
        }
        if self
          .cleanup_incomplete_resource(
            hub,
            IncompleteResourceRef {
              tenant_id,
              engine_id: engine,
              resource_id: row.resource_id,
              incarnation: row.incarnation,
            },
            abort,
          )
          .await?
        {
          recovered += 1;
        }
      }
      if should_stop() {
        return Err(Error::Spi(TenantErr::Cancelled));
      }
      let Some(next) = next_start else {
        break;
      };
      start = next;
    }
    Ok((recovered, deferred))
  }

  pub(crate) async fn scan_resource_page(
    &self,
    tenant_id: TenantId,
    start: &[u8],
  ) -> Result<(Vec<ResourceRow>, Option<Vec<u8>>)> {
    self
      .scan_resource_page_with_deadline(tenant_id, start, None)
      .await
  }

  pub(crate) async fn scan_resource_page_with_deadline(
    &self,
    tenant_id: TenantId,
    start: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> Result<(Vec<ResourceRow>, Option<Vec<u8>>)> {
    let limit = RESOURCE_RECOVERY_PAGE_LIMIT;
    let shard = ShardKey::from_u64(tenant_id.get());
    let txn = self
      .begin_rel_with_deadline(tenant_id, ResourceRow::TABLE, deadline)
      .await?;
    let range = RowRange::forward(shard, start.to_vec(), Vec::new(), limit);
    let mut scan = txn.scan(ResourceRow::TABLE, &range).await?;
    let mut batch = RowBatch::new();
    let mut scratch = RowScratch::new();
    let mut rows = Vec::new();
    let mut last_resource_id = 0u64;
    while rows.len() < limit && scan.next_batch(&mut batch, limit - rows.len()).await? > 0 {
      for raw in batch.iter() {
        let row: ResourceRow = decode_row_buf(raw, &mut scratch)?;
        last_resource_id = row.resource_id;
        rows.push(row);
      }
    }
    txn.rollback().await?;
    let next_start = if rows.len() < limit {
      None
    } else {
      last_resource_id.checked_add(1).map(|next_id| {
        ResourceRowKey {
          tenant_id: tenant_id.get(),
          resource_id: next_id,
        }
        .to_handle()
        .into_vec()
      })
    };
    Ok((rows, next_start))
  }

  /// Lists resources belonging to `tenant_id` that are not yet retired
  /// (active, provisioning, or retiring).
  pub async fn pending_retire_resources_of(
    &self,
    tenant_id: TenantId,
  ) -> Result<Vec<ResourceRecord>> {
    let mut start = Vec::new();
    let mut out = Vec::new();
    loop {
      let (rows, next_start) = self.scan_resource_page(tenant_id, &start).await?;
      for row in rows {
        if ResourceState::from_u8(row.state) != Some(ResourceState::Retired) {
          out.push(ResourceRecord::from_row(row, None));
        }
      }
      let Some(next) = next_start else {
        break;
      };
      start = next;
    }
    Ok(out)
  }
}
