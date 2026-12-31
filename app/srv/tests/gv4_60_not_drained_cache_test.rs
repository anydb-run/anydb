//! GV4_60 regression tests: bounded not-drained negative cache for `NodeCoreKvDispatch`.

#![cfg(feature = "role-kv")]

use std::{cell::RefCell, rc::Rc};

use anydb_srv::server::node_kv::NotDrainedCache;

const NOT_DRAINED_TTL_MS: u64 = 25;

#[test]
fn not_drained_cache_evicts_oldest_entry_at_cap() {
  let mut cache = NotDrainedCache::with_cap(4);
  assert!(cache.is_empty());
  for shard in 0..4_u64 {
    cache.remember((shard, None), shard);
  }
  assert!(!cache.is_empty());
  assert_eq!(cache.len(), 4);
  cache.remember((9, Some(1)), 4);
  assert_eq!(cache.len(), 4);
  assert!(!cache.is_cached(&(0, None), 4));
  assert!(cache.is_cached(&(1, None), 4));
  assert!(cache.is_cached(&(9, Some(1)), 4));
}

#[test]
fn not_drained_cache_reprobes_after_ttl_expiry() {
  let mut cache = NotDrainedCache::with_cap(2);
  let key = (3, Some(7));
  cache.remember(key, 100);
  assert!(cache.is_cached(&key, 100 + NOT_DRAINED_TTL_MS - 1));
  assert!(!cache.is_cached(&key, 100 + NOT_DRAINED_TTL_MS));
  cache.remember(key, 100 + NOT_DRAINED_TTL_MS);
  assert!(cache.is_cached(&key, 100 + NOT_DRAINED_TTL_MS * 2 - 1));
}

#[test]
fn not_drained_cache_leaves_no_residual_after_drop() {
  let key = (11, Some(5));
  let cache = Rc::new(RefCell::new(NotDrainedCache::with_cap(2)));
  cache.borrow_mut().remember(key, 20);
  let weak = Rc::downgrade(&cache);
  drop(cache);
  assert!(weak.upgrade().is_none());
  let fresh = NotDrainedCache::with_cap(2);
  assert!(fresh.is_empty());
  assert!(!fresh.is_cached(&key, 20));
}
