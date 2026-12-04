//! Per-core `<prefix>_sys` tenant snapshot cache.
//!
//! Snapshots are loaded once by the infra core and installed into a fixed
//! capacity [`BoundedLru`]; a login then costs one cache probe instead of a
//! cross-keyspace read. The name index maps a routing name to its tenant id so
//! the first login for a name is also O(1).

use std::rc::Rc;

use anydb_base::TenantId;
use anydb_catalog::BoundedLru;
use hipstr::LocalHipStr;

use crate::{
  error::{Error, Result},
  model::TenantSnapshot,
};

/// Cross-core tenant invalidation payload.
///
/// Every field is a plain integer, so one message crosses `hio` mesh channels
/// as a `Copy` POD without any allocator or atomic involvement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TenantInvalidation {
  /// Tenant whose `<prefix>_sys` rows changed.
  pub tenant_id: TenantId,
}

/// Fixed-capacity cache of tenant snapshots and their routing names.
pub struct TenantCache {
  entry: BoundedLru<TenantId, Rc<TenantSnapshot>>,
  name_index: BoundedLru<LocalHipStr<'static>, TenantId>,
}

impl TenantCache {
  /// Creates a cache holding at most `cap` tenants.
  pub fn new(cap: usize) -> Result<Self> {
    Ok(Self {
      entry: BoundedLru::new(cap).map_err(|_| Error::Capacity { cap })?,
      name_index: BoundedLru::new(cap).map_err(|_| Error::Capacity { cap })?,
    })
  }

  /// Capacity in tenants.
  #[inline]
  pub fn capacity(&self) -> usize {
    self.entry.capacity()
  }

  /// Number of resident tenant snapshots.
  #[inline]
  pub fn len(&self) -> usize {
    self.entry.len()
  }

  /// Whether no tenant snapshot is resident.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.entry.is_empty()
  }

  /// Installs or refreshes one tenant snapshot.
  ///
  /// A rename removes the previous name hint in the same step, so the old
  /// routing name can never resolve to the refreshed tenant.
  pub fn install(&mut self, snapshot: TenantSnapshot) -> Rc<TenantSnapshot> {
    let tenant_id = snapshot.meta.tenant_id;
    let name = snapshot.meta.name.clone();
    if let Some(previous) = self.entry.peek(&tenant_id)
      && previous.meta.name.as_str() != name.as_str()
    {
      let old_name = previous.meta.name.clone();
      self.name_index.remove(&old_name);
    }
    let entry = Rc::new(snapshot);
    self.name_index.insert(name, tenant_id);
    self.entry.insert(tenant_id, Rc::clone(&entry));
    entry
  }

  /// Reads one resident tenant snapshot.
  #[inline]
  pub fn snapshot(&self, tenant_id: TenantId) -> Option<Rc<TenantSnapshot>> {
    self.entry.get(&tenant_id)
  }

  /// Resolves one routing name to its resident snapshot.
  pub fn tenant_by_name(&mut self, name: &str) -> Result<Rc<TenantSnapshot>> {
    let name_key = LocalHipStr::from(name);
    if let Some(tenant_id) = self.name_index.get(&name_key) {
      if let Some(snapshot) = self.entry.peek(&tenant_id)
        && snapshot.meta.name.as_str() == name
      {
        return Ok(snapshot);
      }
      // A stale hint from an older revision or an evicted snapshot must not
      // resolve to a different tenant with the same id.
      self.name_index.remove(&name_key);
    }
    let tenant_id = self.scan_name(name)?;
    self
      .snapshot(tenant_id)
      .ok_or(Error::TenantNotResident { tenant_id })
  }

  /// Searches the resident snapshots for `name` and refreshes the name index.
  fn scan_name(&mut self, name: &str) -> Result<TenantId> {
    let mut found = None;
    self.entry.for_each(|tenant_id, snapshot| {
      if snapshot.meta.name.as_str() == name {
        found = Some(*tenant_id);
      }
    });
    match found {
      Some(tenant_id) => {
        self.name_index.insert(LocalHipStr::from(name), tenant_id);
        Ok(tenant_id)
      }
      None => Err(Error::UnknownTenant),
    }
  }

  /// Drops one tenant snapshot after a CDC invalidation.
  ///
  /// The name hint is validated on the next lookup, so a login that races the
  /// reload reports [`Error::UnknownTenant`] instead of serving stale
  /// metadata, and the reload overwrites the hint.
  #[inline]
  pub fn invalidate(&mut self, tenant_id: TenantId) {
    self.entry.remove(&tenant_id);
  }

  /// Drops every resident snapshot.
  pub fn clear(&mut self) {
    self.entry.clear();
    self.name_index.clear();
  }

  /// Trims the cache to half its capacity.
  pub fn reclaim(&self) {
    self.entry.reclaim();
    self.name_index.reclaim();
  }
}
