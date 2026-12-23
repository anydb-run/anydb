//! PostgreSQL static-dispatch `TenantDestroySpi` composition.
//!
//! Combines [`PgTenantDestroy`] (physical PostgreSQL database/table teardown)
//! with [`TenantPlane`] (cascade control-plane retirement and metadata cleanup)
//! behind [`anydb_spi_tenant::TenantDestroySpi`].

use anydb_pg_engine::{EngineCtx, PgTenantDestroy};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{Result as SpiResult, TenantDestroySpi};
use anydb_spi_type::{DeadlineMs, TenantId};

/// Static-dispatch PostgreSQL + control-plane tenant destroy coordinator.
pub(crate) struct StaticTenantDestroy<'a, B: KvStore + Clone + 'static> {
  engine: &'a EngineCtx<B>,
}

impl<'a, B: KvStore + Clone + 'static> StaticTenantDestroy<'a, B> {
  /// Binds a tenant destroy coordinator to `engine`.
  #[inline]
  #[must_use]
  pub(crate) const fn new(engine: &'a EngineCtx<B>) -> Self {
    Self { engine }
  }
}

impl<B: KvStore + Clone + 'static> TenantDestroySpi for StaticTenantDestroy<'_, B> {
  async fn prepare_tenant_destroy(
    &self,
    tenant_id: TenantId,
    deadline: Option<DeadlineMs>,
  ) -> SpiResult<u64> {
    let pg = PgTenantDestroy::new(self.engine)
      .prepare_tenant_destroy(tenant_id, deadline)
      .await?;
    let token = self
      .engine
      .tenant_plane()
      .prepare_tenant_destroy(tenant_id, deadline)
      .await?;
    Ok(token.max(pg))
  }

  async fn finish_tenant_destroy(
    &self,
    tenant_id: TenantId,
    reclaim_token: u64,
    deadline: Option<DeadlineMs>,
  ) -> SpiResult<()> {
    PgTenantDestroy::new(self.engine)
      .finish_tenant_destroy(tenant_id, reclaim_token, deadline)
      .await?;
    self
      .engine
      .tenant_plane()
      .finish_tenant_destroy(tenant_id, reclaim_token, deadline)
      .await
  }
}
