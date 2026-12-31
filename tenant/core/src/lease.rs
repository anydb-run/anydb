//! Indexed connection-lease registry supporting O(tenant_conns) retirement and O(log L) expiration.

use core::mem::swap;
use std::{cmp::Reverse, collections::BinaryHeap, rc::Rc};

use anydb_spi_type::{EngineId, PrincipalId, TenantId};
use hio_sync::Notify;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

type FreshExpiry = (u64, u64, u64);
type GraceExpiry = (u64, u64);

struct ActiveLease {
  tenant_id: TenantId,
  principal_id: PrincipalId,
  engine_id: EngineId,
  expires_ms: u64,
  seq_gen: u64,
}

struct GraceEntry {
  tenant_id: TenantId,
  engine_id: EngineId,
  release_at_ms: u64,
}

/// Per-core lease index keyed by lease id, tenant id, scope, and expiration deadline.
pub(crate) struct LeaseRegistry {
  leases: HashMap<u64, ActiveLease>,
  by_tenant: HashMap<u64, HashSet<u64>>,
  scope_cnts: HashMap<(TenantId, EngineId), usize>,
  fresh_set: HashSet<u64>,
  fresh_heap: BinaryHeap<Reverse<FreshExpiry>>,
  renewed_ids: HashSet<u64>,
  renewed_until: Option<u64>,
  grace_entries: HashMap<u64, GraceEntry>,
  grace_by_tenant: HashMap<u64, HashSet<u64>>,
  grace_heap: BinaryHeap<Reverse<GraceExpiry>>,
  grace_notify: Rc<Notify>,
  gen_seq: u64,
  grace_seq: u64,
}

impl LeaseRegistry {
  pub(crate) fn new() -> Self {
    Self {
      leases: HashMap::new(),
      by_tenant: HashMap::new(),
      scope_cnts: HashMap::new(),
      fresh_set: HashSet::new(),
      fresh_heap: BinaryHeap::new(),
      renewed_ids: HashSet::new(),
      renewed_until: None,
      grace_entries: HashMap::new(),
      grace_by_tenant: HashMap::new(),
      grace_heap: BinaryHeap::new(),
      grace_notify: Rc::new(Notify::new()),
      gen_seq: 1,
      grace_seq: 1,
    }
  }

  #[inline]
  pub(crate) fn active_cnt(&self) -> usize {
    self.leases.len()
  }

  #[inline]
  pub(crate) fn grace_cnt(&self) -> usize {
    self.grace_entries.len()
  }

  #[inline]
  pub(crate) fn scope_cnt(&self) -> usize {
    self.scope_cnts.len()
  }

  #[inline]
  pub(crate) fn grace_notify(&self) -> Rc<Notify> {
    Rc::clone(&self.grace_notify)
  }

  pub(crate) fn next_grace_deadline_ms(&mut self) -> Option<u64> {
    while let Some(&Reverse((release_at_ms, gid))) = self.grace_heap.peek() {
      if self.grace_entries.contains_key(&gid) {
        return Some(release_at_ms);
      }
      self.grace_heap.pop();
    }
    None
  }

  pub(crate) fn acquire(
    &mut self,
    lease_id: u64,
    tenant_id: TenantId,
    principal_id: PrincipalId,
    engine_id: EngineId,
    expires_ms: u64,
  ) {
    let seq_gen = self.gen_seq;
    self.gen_seq = self.gen_seq.saturating_add(1);
    self.leases.insert(
      lease_id,
      ActiveLease {
        tenant_id,
        principal_id,
        engine_id,
        expires_ms,
        seq_gen,
      },
    );
    self
      .by_tenant
      .entry(tenant_id.get())
      .or_default()
      .insert(lease_id);
    self.fresh_set.insert(lease_id);
    self
      .fresh_heap
      .push(Reverse((expires_ms, lease_id, seq_gen)));
    *self.scope_cnts.entry((tenant_id, engine_id)).or_insert(0) += 1;
  }

  pub(crate) fn release(&mut self, lease_id: u64, grace_release_at_ms: Option<u64>) -> bool {
    let Some(entry) = self.leases.remove(&lease_id) else {
      return false;
    };
    let _ = entry.principal_id;
    self.fresh_set.remove(&lease_id);
    self.renewed_ids.remove(&lease_id);
    self.remove_tenant_lease_ref(entry.tenant_id, lease_id);
    self.tidy_active_cohorts();
    if let Some(release_at_ms) = grace_release_at_ms {
      let gid = self.grace_seq;
      self.grace_seq = self.grace_seq.saturating_add(1);
      self.grace_entries.insert(
        gid,
        GraceEntry {
          tenant_id: entry.tenant_id,
          engine_id: entry.engine_id,
          release_at_ms,
        },
      );
      self
        .grace_by_tenant
        .entry(entry.tenant_id.get())
        .or_default()
        .insert(gid);
      self.grace_heap.push(Reverse((release_at_ms, gid)));
      self.grace_notify.notify_one();
    } else {
      self.dec_scope(entry.tenant_id, entry.engine_id);
    }
    true
  }

  pub(crate) fn retire_tenant(&mut self, tenant_id: TenantId) {
    if let Some(id_set) = self.by_tenant.remove(&tenant_id.get()) {
      for lease_id in id_set {
        if let Some(entry) = self.leases.remove(&lease_id) {
          self.fresh_set.remove(&lease_id);
          self.renewed_ids.remove(&lease_id);
          self.dec_scope(entry.tenant_id, entry.engine_id);
        }
      }
      self.tidy_active_cohorts();
      self.maybe_compact_fresh_heap();
    }
    if let Some(gid_set) = self.grace_by_tenant.remove(&tenant_id.get()) {
      for gid in gid_set {
        if let Some(entry) = self.grace_entries.remove(&gid) {
          self.dec_scope(entry.tenant_id, entry.engine_id);
        }
      }
      if self.grace_entries.is_empty() {
        self.grace_heap.clear();
      } else {
        self.maybe_compact_grace_heap();
      }
    }
  }

  pub(crate) fn renew_li(&mut self, now_ms: u64, ttl_ms: u64) -> usize {
    if let Some(until) = self.renewed_until
      && now_ms >= until
    {
      let expired_ids: Vec<u64> = self.renewed_ids.drain().collect();
      for lease_id in expired_ids {
        self.evict_active_lease(lease_id);
      }
      self.renewed_until = None;
    }

    while let Some(&Reverse((exp, lease_id, seq_gen))) = self.fresh_heap.peek() {
      if exp > now_ms {
        break;
      }
      self.fresh_heap.pop();
      if self
        .leases
        .get(&lease_id)
        .is_some_and(|e| e.seq_gen == seq_gen)
        && self.fresh_set.remove(&lease_id)
      {
        self.evict_active_lease(lease_id);
      }
    }

    if !self.fresh_set.is_empty() {
      if self.renewed_ids.is_empty() {
        swap(&mut self.renewed_ids, &mut self.fresh_set);
      } else {
        for lease_id in self.fresh_set.drain() {
          self.renewed_ids.insert(lease_id);
        }
      }
      self.fresh_heap.clear();
    }

    self.renewed_until = (!self.renewed_ids.is_empty()).then_some(now_ms.saturating_add(ttl_ms));
    self.renewed_ids.len()
  }

  pub(crate) fn flush_grace(&mut self, now_ms: u64) -> usize {
    let mut flushed = 0usize;
    while let Some(&Reverse((release_at_ms, gid))) = self.grace_heap.peek() {
      if release_at_ms > now_ms {
        break;
      }
      self.grace_heap.pop();
      if let Some(entry) = self.grace_entries.remove(&gid) {
        self.remove_tenant_grace_ref(entry.tenant_id, gid);
        self.dec_scope(entry.tenant_id, entry.engine_id);
        flushed = flushed.saturating_add(1);
      }
    }
    if self.grace_entries.is_empty() {
      self.grace_heap.clear();
    }
    flushed
  }

  fn evict_active_lease(&mut self, lease_id: u64) {
    if let Some(entry) = self.leases.remove(&lease_id) {
      self.remove_tenant_lease_ref(entry.tenant_id, lease_id);
      self.dec_scope(entry.tenant_id, entry.engine_id);
    }
  }

  fn remove_tenant_lease_ref(&mut self, tenant_id: TenantId, lease_id: u64) {
    let empty = if let Some(set) = self.by_tenant.get_mut(&tenant_id.get()) {
      set.remove(&lease_id);
      set.is_empty()
    } else {
      false
    };
    if empty {
      self.by_tenant.remove(&tenant_id.get());
    }
  }

  fn remove_tenant_grace_ref(&mut self, tenant_id: TenantId, gid: u64) {
    let empty = if let Some(set) = self.grace_by_tenant.get_mut(&tenant_id.get()) {
      set.remove(&gid);
      set.is_empty()
    } else {
      false
    };
    if empty {
      self.grace_by_tenant.remove(&tenant_id.get());
    }
  }

  fn dec_scope(&mut self, tenant_id: TenantId, engine_id: EngineId) {
    let key = (tenant_id, engine_id);
    let remove = if let Some(cnt) = self.scope_cnts.get_mut(&key) {
      *cnt = cnt.saturating_sub(1);
      *cnt == 0
    } else {
      false
    };
    if remove {
      self.scope_cnts.remove(&key);
    }
  }

  fn tidy_active_cohorts(&mut self) {
    if self.renewed_ids.is_empty() {
      self.renewed_until = None;
    }
    if self.fresh_set.is_empty() {
      self.fresh_heap.clear();
    }
  }

  fn maybe_compact_fresh_heap(&mut self) {
    let limit = self.fresh_set.len().saturating_mul(4).max(4096);
    if self.fresh_heap.len() <= limit {
      return;
    }
    self.fresh_heap.clear();
    for &lease_id in &self.fresh_set {
      if let Some(entry) = self.leases.get(&lease_id) {
        self
          .fresh_heap
          .push(Reverse((entry.expires_ms, lease_id, entry.seq_gen)));
      }
    }
  }

  fn maybe_compact_grace_heap(&mut self) {
    let limit = self.grace_entries.len().saturating_mul(4).max(4096);
    if self.grace_heap.len() <= limit {
      return;
    }
    self.grace_heap.clear();
    for (&gid, entry) in &self.grace_entries {
      self.grace_heap.push(Reverse((entry.release_at_ms, gid)));
    }
  }
}
