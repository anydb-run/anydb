//! Catalog GC queue advancement shared by every engine front end.

use core::cell::RefCell;

pub(crate) use anydb_ddl::CatalogGcQueue;
use anydb_ddl::{GcRun, GcTarget, SafePointPlane};
use anydb_spi_kv::KvStore;
use anydb_spi_type::KeyspaceCodec;

use crate::error::{Error, Result};

/// Advances the safe point of `keyspace` and drains eligible GC tasks.
///
/// # Errors
///
/// Returns a non-positive GC TTL configuration failure, or the advance/drain
/// failure.
pub async fn advance_gc<P: SafePointPlane, B: KvStore>(
  slot: &RefCell<CatalogGcQueue>,
  keyspace: &KeyspaceCodec,
  safe_point: &P,
  backend: &B,
  run: GcRun<'_>,
) -> Result<usize> {
  if run.policy.ttl <= 0 {
    return Err(Error::config("gc ttl must be positive"));
  }
  Ok(anydb_ddl::advance_gc(slot, keyspace, safe_point, backend, run).await?)
}

/// Advances the safe point of `keyspace` and drains routed multi-keyspace targets.
///
/// # Errors
///
/// Returns a non-positive GC TTL configuration failure, or the advance/drain
/// failure.
pub async fn advance_gc_routed<P: SafePointPlane, B: KvStore>(
  slot: &RefCell<CatalogGcQueue>,
  target_li: &[GcTarget<'_, B>],
  keyspace: &KeyspaceCodec,
  safe_point: &P,
  backend: &B,
  run: GcRun<'_>,
) -> Result<usize> {
  if run.policy.ttl <= 0 {
    return Err(Error::config("gc ttl must be positive"));
  }
  Ok(anydb_ddl::advance_gc_routed(slot, target_li, keyspace, safe_point, backend, run).await?)
}
