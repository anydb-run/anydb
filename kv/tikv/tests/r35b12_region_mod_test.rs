//! Local region cache stale-route regression migrated from inline module.

use std::rc::Rc;

use anydb_kv::{LocalRegionCache, RegionMeta};
use anydb_kv_proto::metapb;

fn cached(id: u64, start: &[u8], end: &[u8], version: u64) -> RegionMeta {
  RegionMeta {
    id,
    start_key: start.to_vec(),
    end_key: end.to_vec(),
    epoch: metapb::RegionEpoch {
      conf_ver: 1,
      version,
    },
    leader: None,
    peer_li: Vec::new(),
    term: 0,
    store_id: id,
    bucket: None,
    context_cache: Default::default(),
  }

}

#[test]
fn insert_route_rejects_stale_epoch_and_retains_entry() {
  let mut cache = LocalRegionCache::new(8);
  cache.insert(cached(1, b"a", b"z", 2));
  let current = Rc::clone(&cache.by_id(1).expect("resident"));
  let old = cache
    .insert_route_rejected_stale_for_test(cached(1, b"a", b"m", 1))
    .expect("stale route must be rejected");
  assert!(Rc::ptr_eq(&old, &current));
  assert_eq!(old.end_key, b"z");
  assert!(Rc::ptr_eq(&cache.by_id(1).expect("kept"), &current));
  assert_eq!(cache.len(), 1);
}
