//! PostgreSQL static-dispatch `TenantDestroySpi` composition.
//!
//! Combines [`PgTenantDestroy`] (physical PostgreSQL database/table teardown)
//! with [`TenantPlane`] (cascade control-plane retirement and metadata cleanup)
//! behind [`anydb_spi_tenant::TenantDestroySpi`].

use anydb_base::{OrgId, now_ms};
#[cfg(feature = "dns")]
use anydb_dns_core::DnsPlane;
#[cfg(feature = "mail_send")]
use anydb_mail_core::MailPlane;
use anydb_pg_engine::{EngineCtx, PgTenantDestroy};
use anydb_rel_sys::{
  GlobalRouteRow, GlobalRouteRowKey, TenantRetireTaskRow, TenantRetireTaskRowKey,
};
use anydb_spi_kv::KvStore;
#[cfg(feature = "mail_send")]
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  PutCond, RangeSpec,
};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::{
  EngineChain, EngineHub, TenantDestroySpi, TenantErr, TenantPlaneSpi, TenantResult,
};
#[cfg(feature = "mail_send")]
use anydb_spi_type::Epoch;
use anydb_spi_type::{DatabaseId, DeadlineMs, EngineId, SchemaId, TenantId};
use anydb_tenant::{Error as TenantError, TenantPlane};

use crate::server::engine_hub::node_engine_hub;

/// Minimal `ObjStore` placeholder used solely for KV-only `MailPlane::cascade_purge_tenant`.
#[cfg(feature = "mail_send")]
struct PurgeOnlyObjStore;

#[cfg(feature = "mail_send")]
impl ObjStore for PurgeOnlyObjStore {
  async fn put(&self, _key: &ObjKey, _data: &[u8], _cond: PutCond) -> ObjResult<ObjMeta> {
    Err(ObjErr::Protocol(
      "object writes unavailable during tenant cascade purge".into(),
    ))
  }

  async fn get(&self, _key: &ObjKey) -> ObjResult<ObjData> {
    Err(ObjErr::NotFound)
  }

  async fn range_read(&self, _key: &ObjKey, _range: RangeSpec) -> ObjResult<Vec<u8>> {
    Err(ObjErr::NotFound)
  }

  async fn head(&self, _key: &ObjKey) -> ObjResult<ObjMeta> {
    Err(ObjErr::NotFound)
  }

  async fn delete(&self, _key: &ObjKey, _cond: DeleteCond) -> ObjResult<bool> {
    Ok(false)
  }

  async fn list_page(&self, _req: &ListPageReq) -> ObjResult<ListPage> {
    Err(ObjErr::Protocol(
      "object listings unavailable during tenant cascade purge".into(),
    ))
  }

  async fn fence_epoch(&self, _scope: &str, _epoch: Epoch) -> ObjResult<Epoch> {
    Err(ObjErr::Protocol(
      "object epoch fencing unavailable during tenant cascade purge".into(),
    ))
  }
}

/// Pending retirement marker kind written to `global_route` until cleanup finishes.
const ROUTE_KIND_RETIRE_PENDING: u8 = 4;

/// Static-dispatch PostgreSQL + control-plane tenant destroy coordinator.
pub(crate) struct StaticTenantDestroy<
  'a,
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static = TenantPlane<B>,
> {
  engine: &'a EngineCtx<B, P>,
}

impl<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> StaticTenantDestroy<'a, B, P> {
  /// Binds a tenant destroy coordinator to `engine`.
  #[inline]
  #[must_use]
  pub(crate) const fn new(engine: &'a EngineCtx<B, P>) -> Self {
    Self { engine }
  }

  /// Finishes a durable retirement by dropping PostgreSQL databases for the
  /// whole subtree and retiring registered resources through `hub`.
  pub(crate) async fn finish_tenant_destroy_with_hub<H: EngineChain>(
    &self,
    hub: &EngineHub<H>,
    tenant_id: TenantId,
    reclaim_token: u64,
    deadline: Option<DeadlineMs>,
  ) -> TenantResult<()> {
    if let Some(dl) = deadline
      && now_ms() > dl.get()
    {
      return Err(TenantErr::Timeout);
    }
    if tenant_id.is_root() {
      return Err(TenantErr::PermissionDenied);
    }
    if reclaim_token == 0 {
      return Err(TenantErr::InvalidArgument("reclaim token must be non-zero"));
    }
    let plane = self.engine.tenant_plane();
    let (task, marker) = {
      let txn = self
        .engine
        .rel_catalog()
        .begin(
          TenantId::ROOT,
          DatabaseId::new(0),
          SchemaId::new(0),
          TenantRetireTaskRow::TABLE,
        )
        .await
        .map_err(TenantError::from)?;
      let task = TenantRetireTaskRow::get(
        &txn,
        &TenantRetireTaskRowKey {
          root_id: TenantId::ROOT.get(),
          task_id: reclaim_token,
        },
      )
      .await
      .map_err(TenantError::from)?;
      let marker = GlobalRouteRow::get(
        &txn,
        &GlobalRouteRowKey {
          route_key: format!("retire_done:{:020}", tenant_id.get()),
        },
      )
      .await
      .map_err(TenantError::from)?;
      txn.rollback().await.map_err(TenantError::from)?;
      (task, marker)
    };
    let marker_mismatch = marker.is_some_and(|row| {
      row.kind != ROUTE_KIND_RETIRE_PENDING
        || row.resource_id != reclaim_token
        || row.tenant_id != tenant_id.get()
    });
    let task_mismatch = task
      .as_ref()
      .is_none_or(|row| row.tenant_id != tenant_id.get());
    let direct_retirement = task
      .as_ref()
      .is_some_and(|row| TenantPlane::<B>::is_direct_retirement(row));
    if marker_mismatch || task_mismatch || direct_retirement {
      return plane
        .finish_tenant_destroy_with_hub(hub, tenant_id, reclaim_token, deadline)
        .await;
    }
    let tenant_li = plane.collect_subtree_postorder(tenant_id).await?;
    for &node_id in &tenant_li {
      let resource_li = plane.pending_retire_resources_of(node_id).await?;
      if resource_li
        .iter()
        .any(|resource| !hub.is_registered(EngineId::new(resource.engine_id)))
      {
        return Err(TenantErr::EngineNotRegistered);
      }
    }
    for &node_id in &tenant_li {
      if let Some(dl) = deadline
        && now_ms() > dl.get()
      {
        return Err(TenantErr::Timeout);
      }
      PgTenantDestroy::new(self.engine)
        .finish_tenant_destroy(node_id, reclaim_token, deadline)
        .await?;
      #[cfg(feature = "mail_send")]
      {
        let mail_plane = MailPlane::new(self.engine.backend.clone(), PurgeOnlyObjStore)
          .map_err(|err| TenantErr::Backend(format!("mail purge init failed: {err}").into()))?;
        mail_plane
          .cascade_purge_tenant(node_id)
          .await
          .map_err(|err| TenantErr::Backend(format!("mail cascade purge failed: {err}").into()))?;
      }
      #[cfg(feature = "dns")]
      {
        let dns_plane = DnsPlane::new(self.engine.backend.clone())
          .map_err(|err| TenantErr::Backend(format!("dns purge init failed: {err}").into()))?;
        dns_plane
          .cascade_purge_tenant(node_id)
          .await
          .map_err(|err| TenantErr::Backend(format!("dns cascade purge failed: {err}").into()))?;
      }
    }
    if let Some(dl) = deadline
      && now_ms() > dl.get()
    {
      return Err(TenantErr::Timeout);
    }
    plane
      .finish_tenant_destroy_with_hub(hub, tenant_id, reclaim_token, deadline)
      .await?;
    for node_id in tenant_li {
      self.engine.invalidate_org_cache(OrgId::new(node_id.get()));
    }
    Ok(())
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> TenantDestroySpi
  for StaticTenantDestroy<'_, B, P>
{
  async fn prepare_tenant_destroy(
    &self,
    tenant_id: TenantId,
    deadline: Option<DeadlineMs>,
  ) -> TenantResult<u64> {
    let tenant_li = self
      .engine
      .tenant_plane()
      .collect_subtree_postorder(tenant_id)
      .await?;
    for node_id in tenant_li {
      PgTenantDestroy::new(self.engine)
        .prepare_tenant_destroy(node_id, deadline)
        .await?;
    }
    self
      .engine
      .tenant_plane()
      .prepare_tenant_destroy(tenant_id, deadline)
      .await
  }

  async fn finish_tenant_destroy(
    &self,
    tenant_id: TenantId,
    reclaim_token: u64,
    deadline: Option<DeadlineMs>,
  ) -> TenantResult<()> {
    let hub = node_engine_hub();
    self
      .finish_tenant_destroy_with_hub(&hub, tenant_id, reclaim_token, deadline)
      .await
  }
}
