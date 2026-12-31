//! Shared per-store active-tenant discovery cache and colocated shard seek for
//! shard-local schedulers.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_type::{TableId, TenantId};
use ihash::{HashSet, HashSetExt};
use wsieve::DueHintCache;

use crate::{
  DecodedKey, RelResult, ShardKey, decode_kv_key, rel_colocated_domain_range, rel_table_range,
};

/// One colocated tenant shard hit reported by [`scan_colocated_tenant`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ColocatedTenantHit {
  /// Tenant owning the colocated shard.
  pub tenant_id: TenantId,
  /// Lowest table inside the requested range found in that shard.
  pub table: TableId,
}

/// Per-store cache of active tenant shards discovered from colocated KV rows.
///
/// Handles sharing one hub observe commit notifications, epoch invalidations and
/// due-hint evictions immediately without global per-thread state.
#[derive(Clone)]
pub struct ActiveTenantHub {
  active_tenants: Rc<RefCell<HashSet<TenantId>>>,
  discovered_once: Rc<Cell<bool>>,
  discovered_epoch: Rc<Cell<u64>>,
  needs_rescan: Rc<Cell<bool>>,
  due_hints: DueHintCache<TenantId>,
}

impl Default for ActiveTenantHub {
  fn default() -> Self {
    Self::new()
  }
}

impl ActiveTenantHub {
  /// Creates an isolated per-store active-tenant discovery cache.
  #[must_use]
  pub fn new() -> Self {
    Self {
      active_tenants: Rc::new(RefCell::new(HashSet::new())),
      discovered_once: Rc::new(Cell::new(false)),
      discovered_epoch: Rc::new(Cell::new(0)),
      needs_rescan: Rc::new(Cell::new(false)),
      due_hints: DueHintCache::default(),
    }
  }

  /// Registers a tenant whose shard transaction has committed on the underlying store.
  pub fn notify_tenant_committed(&self, tenant_id: TenantId) {
    self.due_hints.invalidate(&tenant_id);
    self.active_tenants.borrow_mut().insert(tenant_id);
  }

  /// Registers multiple tenants whose shard transactions have committed on the underlying store.
  pub fn notify_tenants_committed(&self, tenant_li: &[TenantId]) {
    let mut active = self.active_tenants.borrow_mut();
    for &tenant_id in tenant_li {
      self.due_hints.invalidate(&tenant_id);
      active.insert(tenant_id);
    }
  }

  /// Drops a tenant whose shard no longer holds any tracked state.
  pub fn remove_tenant(&self, tenant_id: TenantId) {
    self.active_tenants.borrow_mut().remove(&tenant_id);
  }

  /// Clears cached discovery state and schedules a full colocated rescan on the next probe.
  pub fn refresh(&self) {
    self.due_hints.clear();
    self.active_tenants.borrow_mut().clear();
    self.discovered_once.set(false);
    self.needs_rescan.set(true);
  }

  /// Returns the bounded due hint cache shared by sibling handles.
  #[must_use]
  pub fn due_hints(&self) -> &DueHintCache<TenantId> {
    &self.due_hints
  }

  /// Returns whether `tenant_id` is currently registered as an active shard tenant.
  #[must_use]
  pub fn is_tenant_cached(&self, tenant_id: TenantId) -> bool {
    self.active_tenants.borrow().contains(&tenant_id)
  }

  /// Epoch recorded by the last completed full discovery pass.
  #[must_use]
  pub fn discovered_epoch(&self) -> u64 {
    self.discovered_epoch.get()
  }

  /// Returns whether a full colocated discovery pass is required for `cur_epoch`.
  #[must_use]
  pub fn needs_discovery(&self, cur_epoch: u64) -> bool {
    self.needs_rescan.get()
      || !self.discovered_once.get()
      || self.discovered_epoch.get() != cur_epoch
  }

  /// Prepares a full discovery pass at `cur_epoch`, dropping state from a stale epoch.
  pub fn begin_discovery(&self, cur_epoch: u64) {
    if self.discovered_once.get() && self.discovered_epoch.get() != cur_epoch {
      self.active_tenants.borrow_mut().clear();
      self.discovered_once.set(false);
    }
    self.needs_rescan.set(false);
    self.due_hints.clear();
  }

  /// Records the tenants found by a full pass and pins `cur_epoch` as discovered.
  pub fn finish_discovery(&self, cur_epoch: u64, tenant_li: &[TenantId]) {
    {
      let mut active = self.active_tenants.borrow_mut();
      for &tenant_id in tenant_li {
        active.insert(tenant_id);
      }
    }
    self.discovered_epoch.set(cur_epoch);
    self.discovered_once.set(true);
  }

  /// Returns the cached active tenants ordered by tenant id.
  #[must_use]
  pub fn active_tenant_li(&self) -> Vec<TenantId> {
    let mut tenant_li: Vec<TenantId> = self.active_tenants.borrow().iter().copied().collect();
    tenant_li.sort_unstable_by_key(|tenant_id| tenant_id.get());
    tenant_li
  }
}

/// Seeks distinct colocated tenant shards holding rows of tables in `table_lo..=table_hi`.
///
/// Every tenant shard yields at most the lowest in-range table it holds, and the scan
/// jumps straight to the next tenant shard after each hit instead of walking every row.
pub async fn scan_colocated_tenant<S: KvStore>(
  store: &S,
  table_lo: TableId,
  table_hi: TableId,
) -> RelResult<Vec<ColocatedTenantHit>> {
  let mut hit_li = Vec::new();
  let (mut cursor, end) = rel_colocated_domain_range();
  loop {
    let range = KeyRange::forward(cursor, end.clone(), 1);
    let pair_li = store.scan(&range, None, None).await?;
    let Some(pair) = pair_li.into_iter().next() else {
      break;
    };
    let decoded = match decode_kv_key(&pair.key)? {
      Some(
        DecodedKey::Row { table, shard, .. }
        | DecodedKey::Index { table, shard, .. }
        | DecodedKey::Fts { table, shard, .. },
      ) => Some((table, shard)),
      None => None,
    };
    if let Some((table, shard)) = decoded
      && let Ok(raw_shard) = <[u8; 8]>::try_from(shard)
    {
      // Tables below the range still identify a tenant shard, so jump to the range start.
      if table < table_lo {
        let (lo_cursor, _) = rel_table_range(true, shard, table_lo)?;
        cursor = lo_cursor;
        continue;
      }
      let raw_tenant = u64::from_be_bytes(raw_shard);
      if table <= table_hi
        && let Some(tenant_id) = TenantId::new(raw_tenant)
      {
        hit_li.push(ColocatedTenantHit { tenant_id, table });
      }
      let Some(next_tenant) = raw_tenant.checked_add(1) else {
        break;
      };
      let next_shard = ShardKey::from_u64(next_tenant);
      let (next_cursor, _) = rel_table_range(true, next_shard.as_slice(), TableId::new(0))?;
      cursor = next_cursor;
      continue;
    }
    let mut next = pair.key;
    next.push(0);
    cursor = next;
  }
  Ok(hit_li)
}
