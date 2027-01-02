//! Bounded per-adapter sidecar metadata cache with idle memory reclamation.

use std::{cell::RefCell, collections::VecDeque, rc::Rc};

use hio_exec::{RECLAIM_INTERVAL_NS, try_cached_now_ns, try_now_ns};
use hio_trait::ReclaimHook;
use ihash::HashMap;

use crate::bridge::ResolvedSidecar;

/// Maximum entries kept in the per-adapter metadata/sidecar presence cache.
pub(crate) const META_CACHE_CAP: usize = 8192;
/// Maximum heap bytes retained by a single adapter metadata cache (4 MiB).
pub(crate) const META_CACHE_MAX_BYTES: usize = 4 * 1024 * 1024;
/// Single sidecar entries larger than this threshold bypass the cache (64 KiB).
pub(crate) const META_CACHE_ENTRY_MAX_BYTES: usize = 64 * 1024;
/// Entries retained when soft-trimming an idle metadata cache.
const META_CACHE_IDLE_KEEP: usize = 256;
/// Byte budget retained when soft-trimming an idle metadata cache.
const META_CACHE_IDLE_MAX_BYTES: usize = 256 * 1024;
/// Idle duration before soft-trimming excess metadata cache entries (15s).
const META_CACHE_SOFT_IDLE_NS: u64 = 15 * RECLAIM_INTERVAL_NS;
/// Idle duration after which the metadata cache drains completely to release RSS (60s).
const META_CACHE_DRAIN_NS: u64 = 60 * RECLAIM_INTERVAL_NS;

#[inline]
fn current_now_ns() -> u64 {
  try_cached_now_ns()
    .or_else(|| try_now_ns().ok())
    .unwrap_or(0)
}

struct MetaCacheEntry {
  entry_gen: u64,
  bytes: usize,
  sidecar: Rc<ResolvedSidecar>,
}

#[derive(Default)]
pub(crate) struct MetaCache {
  map: HashMap<Rc<str>, MetaCacheEntry>,
  order: VecDeque<(Rc<str>, u64)>,
  next_gen: u64,
  total_bytes: usize,
  last_used_ns: u64,
}

impl MetaCache {
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.map.is_empty()
  }

  #[inline]
  pub(crate) fn stats(&self) -> (usize, usize) {
    (self.map.len(), self.total_bytes)
  }

  pub(crate) fn get_rc(&mut self, full_key: &str, version: u64) -> Option<Rc<ResolvedSidecar>> {
    let sidecar = self
      .map
      .get(full_key)
      .filter(|entry| entry.sidecar.version == version)
      .map(|entry| Rc::clone(&entry.sidecar))?;
    self.last_used_ns = current_now_ns();
    Some(sidecar)
  }

  pub(crate) fn get_uploaded_ms(&mut self, full_key: &str, version: u64) -> Option<u64> {
    let entry = self
      .map
      .get(full_key)
      .filter(|entry| entry.sidecar.version == version)?;
    self.last_used_ns = current_now_ns();
    entry.sidecar.uploaded_ms
  }

  fn evict_one(&mut self) -> bool {
    while let Some((evict_key, evict_gen)) = self.order.pop_front() {
      if self
        .map
        .get(evict_key.as_ref())
        .is_some_and(|entry| entry.entry_gen == evict_gen)
        && let Some(removed) = self.map.remove(evict_key.as_ref())
      {
        self.total_bytes = self.total_bytes.saturating_sub(removed.bytes);
        return true;
      }
    }
    false
  }

  fn compact_order(&mut self) {
    if self.order.len() <= META_CACHE_CAP.saturating_mul(2) {
      return;
    }
    self.order.retain(|(key, entry_gen)| {
      self
        .map
        .get(key.as_ref())
        .is_some_and(|entry| entry.entry_gen == *entry_gen)
    });
    if self.order.capacity() > META_CACHE_CAP.saturating_mul(4) {
      self.order.shrink_to(META_CACHE_CAP.saturating_mul(2));
    }
  }

  pub(crate) fn insert(&mut self, full_key: &str, sidecar: Rc<ResolvedSidecar>) -> bool {
    let bytes = full_key.len().saturating_add(sidecar.heap_bytes());
    if bytes > META_CACHE_ENTRY_MAX_BYTES {
      self.remove(full_key);
      return false;
    }
    self.last_used_ns = current_now_ns();
    self.next_gen = self.next_gen.wrapping_add(1).max(1);
    let entry_gen = self.next_gen;

    let key_rc = if let Some((existing_key, _)) = self.map.get_key_value(full_key) {
      let key_rc = Rc::clone(existing_key);
      if let Some(prev) = self.map.remove(full_key) {
        self.total_bytes = self.total_bytes.saturating_sub(prev.bytes);
      }
      key_rc
    } else {
      Rc::from(full_key)
    };

    while self.map.len() >= META_CACHE_CAP
      || self.total_bytes.saturating_add(bytes) > META_CACHE_MAX_BYTES
    {
      if !self.evict_one() {
        self.map.clear();
        self.total_bytes = 0;
        break;
      }
    }
    self.order.push_back((Rc::clone(&key_rc), entry_gen));
    self.total_bytes = self.total_bytes.saturating_add(bytes);
    self.map.insert(
      key_rc,
      MetaCacheEntry {
        entry_gen,
        bytes,
        sidecar,
      },
    );
    self.compact_order();
    true
  }

  pub(crate) fn remove(&mut self, full_key: &str) {
    if let Some(removed) = self.map.remove(full_key) {
      self.total_bytes = self.total_bytes.saturating_sub(removed.bytes);
    }
    if self.map.is_empty() {
      self.clear();
    }
  }

  pub(crate) fn clear(&mut self) {
    self.map.clear();
    self.order.clear();
    self.order.shrink_to(0);
    self.map.shrink_to(0);
    self.total_bytes = 0;
  }

  pub(crate) fn reclaim_idle(&mut self, now_ns: u64) {
    if self.map.is_empty() {
      return;
    }
    let idle_ns = now_ns.saturating_sub(self.last_used_ns);
    if idle_ns >= META_CACHE_DRAIN_NS {
      self.clear();
    } else if idle_ns >= META_CACHE_SOFT_IDLE_NS {
      while self.map.len() > META_CACHE_IDLE_KEEP || self.total_bytes > META_CACHE_IDLE_MAX_BYTES {
        if !self.evict_one() {
          break;
        }
      }
      self.compact_order();
      if self.map.is_empty() {
        self.clear();
      }
    }
  }
}

#[derive(Default)]
pub(crate) struct MetaCacheCell(pub(crate) RefCell<MetaCache>);

impl ReclaimHook for MetaCacheCell {
  fn on_reclaim(&self, now_ns: u64) {
    if let Ok(mut cache) = self.0.try_borrow_mut() {
      cache.reclaim_idle(now_ns);
    }
  }

  #[inline]
  fn has_reclaim(&self) -> bool {
    self.0.try_borrow().is_ok_and(|cache| !cache.is_empty())
  }
}
