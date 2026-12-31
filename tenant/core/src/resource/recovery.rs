//! Bounded interrupted-resource recovery sweeps (`IF110`).

use anydb_rel_sys::{GlobalNameRow, GlobalNameRowKey};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::{EngineChain, EngineHub, TenantErr};
use anydb_spi_type::{EngineId, TenantId};
use hio_sync::AbortToken;

use super::{IncompleteResourceRef, race_abort};
use crate::{
  GLOBAL_NAME_RESOURCE_ORG,
  error::{Error, Result},
  model::{RESOURCE_PROVISIONING, RESOURCE_RETIRING},
  plane::TenantPlane,
};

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
        if !matches!(row.state, RESOURCE_PROVISIONING | RESOURCE_RETIRING) {
          continue;
        }
        if row.state == RESOURCE_PROVISIONING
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
}
