//! Two-phase tenant/org/database retirement hook contract.

use core::future::Future;

use anydb_spi_type::{DatabaseId, DeadlineMs, TenantId};

use crate::error::ProtoResult;

/// Engine-side two-phase retirement seam for dropped tenants or databases.
///
/// `prepare_destroy` freezes the engine namespace and returns a durable reclaim
/// token naming the retired generation. `finish_destroy` must be idempotent so
/// retries after partial failures never reclaim a recreated namespace.
pub trait DestroyHost {
  /// Freezes `(tenant_id, db_id)` and returns an opaque reclaim token.
  fn prepare_destroy(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    deadline_ms: DeadlineMs,
  ) -> impl Future<Output = ProtoResult<u64>>;

  /// Reclaims the exact retired generation identified by `reclaim_token`.
  fn finish_destroy(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    reclaim_token: u64,
    deadline_ms: DeadlineMs,
  ) -> impl Future<Output = ProtoResult<()>>;
}
