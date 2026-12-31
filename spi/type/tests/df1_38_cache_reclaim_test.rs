//! Shared idle reclaim adapter tests for bounded caches.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_spi_type::CacheReclaimHook;
use hio_trait::ReclaimHook;
use wsieve::WSieve;

#[test]
fn cache_reclaim_hook_trims_half_and_reports_evicted_keys() {
  let mut cache = WSieve::try_new(8, usize::MAX).expect("cache");
  for key in 0..8_u64 {
    cache.insert(key, key * 2, 0).expect("insert");
  }
  let cache = Rc::new(RefCell::new(cache));
  let evicted = Rc::new(RefCell::new(Vec::new()));
  let hook = CacheReclaimHook::with_on_evict(Rc::clone(&cache), {
    let evicted = Rc::clone(&evicted);
    move |entries: &[(u64, u64, usize)]| {
      evicted
        .borrow_mut()
        .extend(entries.iter().map(|(key, ..)| *key));
    }
  });

  assert!(hook.has_reclaim());
  hook.on_reclaim(0);
  assert_eq!(cache.borrow().len(), 4);
  assert_eq!(evicted.borrow().len(), 4);
  assert!(!hook.has_reclaim());

  hook.on_reclaim(0);
  assert_eq!(cache.borrow().len(), 4);
  assert_eq!(evicted.borrow().len(), 4);
}

#[test]
fn cache_reclaim_hook_shrinks_empty_store() {
  let mut cache = WSieve::try_new(1, usize::MAX).expect("cache");
  cache.insert(7_u64, 70_u64, 0).expect("insert");
  assert!(cache.slot_cnt() > 0);
  let cache = Rc::new(RefCell::new(cache));
  let hook = CacheReclaimHook::new(Rc::clone(&cache));

  hook.on_reclaim(0);
  assert!(cache.borrow().is_empty());
  assert_eq!(cache.borrow().slot_cnt(), 0);
  assert!(!hook.has_reclaim());
}
