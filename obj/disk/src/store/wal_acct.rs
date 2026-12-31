//! Catalog live-byte accounting helpers resolving prior LSM entries before apply.

use anydb_spi_obj::{ObjResult, VolStore};
use ihash::{HashMap, HashMapExt};

use crate::{
  catalog::{CatalogEntry, CatalogScanStats, CommitOp, CommitRecord},
  store::DiskObjStore,
};

/// Returns the object key mutated by `Publish` or `Tombstone` records for live-byte accounting.
#[inline]
pub(crate) fn rec_acct_key(rec: &CommitRecord) -> Option<&str> {
  match &rec.op {
    CommitOp::Publish { key, .. } | CommitOp::Tombstone { key, .. } => Some(key.as_str()),
    _ => None,
  }
}

impl<V: VolStore> DiskObjStore<V> {
  /// Resolves the checkpointed LSM entry shadowed by a first overlay write for `key`.
  pub(crate) async fn prev_lsm_entry_locked(&self, key: &str) -> ObjResult<Option<CatalogEntry>> {
    let lsm = {
      let state = self.catalog.borrow();
      if state.lsm.is_empty() || state.overlay.contains_key(key) {
        return Ok(None);
      }
      state.lsm.clone()
    };
    let mut stats = CatalogScanStats::default();
    lsm.get(key.as_bytes(), &mut stats).await
  }

  /// Prefetches checkpointed LSM entries for distinct staged keys absent from the overlay.
  pub(crate) async fn prefetch_prev_lsm_entries<'a, I>(
    &self,
    key_iter: I,
  ) -> ObjResult<HashMap<String, Option<CatalogEntry>>>
  where
    I: Iterator<Item = &'a str>,
  {
    let lsm = {
      let state = self.catalog.borrow();
      if state.lsm.is_empty() {
        return Ok(HashMap::default());
      }
      state.lsm.clone()
    };
    let mut stats = CatalogScanStats::default();
    let mut out: HashMap<String, Option<CatalogEntry>> = HashMap::new();
    for key in key_iter {
      if out.contains_key(key) || self.catalog.borrow().overlay.contains_key(key) {
        continue;
      }
      let entry = lsm.get(key.as_bytes(), &mut stats).await?;
      out.insert(key.to_owned(), entry);
    }
    Ok(out)
  }
}
