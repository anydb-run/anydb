//! Cross-core invalidation of the per-core declarative partition directory.
//!
//! A committed partition descriptor change arrives as one compact
//! [`anydb_cdc::InvalidationKey`] on every worker core. The worker drops the
//! affected in-memory schemes instead of rebuilding them synchronously, so the
//! next statement reloads the authoritative descriptor from the catalog.

use anydb_base::{DatabaseId, TenantId};
use anydb_kv::KvClient;

use super::Tier2State;

impl<B: KvClient> Tier2State<B> {
  /// Drops every scheme rooted at `table_id` and every parent referencing it.
  pub fn invalidate_partition_table(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    table_id: u64,
  ) -> usize {
    let mut map = self.part_map.borrow_mut();
    let before = map.len();
    map.retain(|(tenant, db, _), entry| {
      if *tenant != tenant_id || *db != db_id {
        return true;
      }
      entry.root_table_id != table_id
        && !entry
          .child_li
          .iter()
          .any(|(_, meta, _)| meta.table_id == table_id)
    });
    before - map.len()
  }

  /// Drops every partition scheme of one `(tenant, database)` pair.
  pub fn invalidate_partition_db(&self, tenant_id: TenantId, db_id: DatabaseId) -> usize {
    let mut map = self.part_map.borrow_mut();
    let before = map.len();
    map.retain(|(tenant, db, _), _| *tenant != tenant_id || *db != db_id);
    before - map.len()
  }

  /// Drops every partition scheme of one tenant.
  pub fn invalidate_partition_tenant(&self, tenant_id: TenantId) -> usize {
    let mut map = self.part_map.borrow_mut();
    let before = map.len();
    map.retain(|(tenant, ..), _| *tenant != tenant_id);
    before - map.len()
  }

  /// Drops every partition scheme after a full-cache invalidation.
  pub fn clear_partition(&self) -> usize {
    let mut map = self.part_map.borrow_mut();
    let dropped = map.len();
    map.clear();
    dropped
  }
}
