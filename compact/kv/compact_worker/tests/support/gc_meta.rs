//! Helpers driving production GC round and periodic metadata sweep entries in tests.

use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{
  ManifestGcTracker, MetaGcSweepCtx, ScopeGcTracker, sweep_discovered_scopes_round,
  sweep_periodic_meta_gc_scopes,
};
use anydb_spi_compact::{CompactErr, CompactResult};
use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_type::Epoch;

/// Ensures `compactions/<scope>/head.acmp` exists so scope discovery observes `scope`.
pub async fn ensure_scope_probe<O: ObjStore + Clone>(obj: &O, scope: &str) {
  let key = ObjKey::parse(&format!("compactions/{scope}/head.acmp")).unwrap();
  if obj.head(&key).await.is_ok() {
    return;
  }
  let mut store = CompactionsStore::new(obj.clone(), scope);
  store.advance_epoch(Epoch(1)).await.unwrap();
}

/// Runs one production SST GC round followed by periodic metadata GC over discovered scopes.
pub async fn sweep_meta_round<O: ObjStore + Clone>(
  obj: &O,
  now_ms: u64,
  min_age_ms: u64,
  manifest_tracker: &mut ManifestGcTracker,
) -> CompactResult<Vec<(Box<str>, CompactErr)>> {
  let mut scope_tracker = ScopeGcTracker::default();
  let round = sweep_discovered_scopes_round(obj, now_ms, 0, &mut scope_tracker).await?;
  let failed_sst_scopes = Default::default();
  sweep_periodic_meta_gc_scopes(
    obj,
    MetaGcSweepCtx {
      scope_li: &round.scope_li,
      manifest_state_map: &round.manifest_state_map,
      failed_sst_scopes: &failed_sst_scopes,
      now_ms,
      min_age_ms,
    },
    manifest_tracker,
  )
  .await
}
