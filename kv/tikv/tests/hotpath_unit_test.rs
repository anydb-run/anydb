//! Region-split scans, bounded cache eviction and TSO batcher lifecycle.

use std::{cell::Cell, error, rc::Rc};

use anydb_kv::{
  BucketMeta, KvError, KvResult, LocalRegionCache, RegionMeta, TsoAlloc, TsoBatcher, TsoSource,
};
use anydb_kv_proto::metapb::{Peer, RegionEpoch};
use hio::{MockRuntime, yield_now};

type TestResult = Result<(), Box<dyn error::Error>>;

fn region(id: u64, start: &[u8], end: &[u8]) -> RegionMeta {
  RegionMeta {
    id,
    start_key: start.to_vec(),
    end_key: end.to_vec(),
    epoch: RegionEpoch {
      conf_ver: 1,
      version: 1,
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
fn split_range_walks_one_scan_and_reports_holes() {
  let mut cache = LocalRegionCache::new(64);
  cache.insert(region(1, b"a", b"m"));
  cache.insert(region(2, b"m", b"t"));
  cache.insert(region(3, b"t", b""));
  let split_li = cache.split_range(b"b", b"z").expect("covered range");
  let id_li: Vec<u64> = split_li.iter().map(|(meta, ..)| meta.id).collect();
  assert_eq!(id_li, [1, 2, 3]);
  assert_eq!(split_li[0].1, b"b");
  assert_eq!(split_li[2].2, b"z");
  // [a, b) is resident, so a scan starting below the first region is a hole.
  assert!(cache.split_range(b"", b"b").is_none());

  let prefix_li = cache.split_range_prefix(b"b", b"zzz", 2);
  assert_eq!(prefix_li.len(), 2);
  let suffix_li = cache.split_range_suffix(b"c", b"t", 8);
  assert_eq!(suffix_li.len(), 2);
  assert_eq!(suffix_li[0].0.id, 2);
  assert_eq!(suffix_li[1].0.id, 1);

  let mut holey = LocalRegionCache::new(64);
  holey.insert(region(1, b"a", b"m"));
  holey.insert(region(2, b"n", b"z"));
  // [m, n) is not resident: a full split must refuse it, a chunked walk stops.
  assert!(holey.split_range(b"b", b"z").is_none());
  assert_eq!(holey.split_range_prefix(b"b", b"z", 8).len(), 1);
}

#[test]
fn bounded_cache_evicts_the_least_recently_used_region() {
  let mut cache = LocalRegionCache::new(4);
  for id in 1..=4 {
    cache.insert(region(id, &[b'a' + id as u8], &[b'a' + id as u8 + 1]));
  }
  // Refresh region 1 so region 2 becomes the least recently used entry.
  assert!(cache.find(b"b").is_some());
  cache.insert(region(5, b"z", b"{"));
  assert_eq!(cache.len(), 4);
  assert!(cache.by_id(1).is_some());
  assert!(
    cache.by_id(2).is_none(),
    "least recently used must be evicted"
  );
  assert!(cache.by_id(5).is_some());
}

#[test]
fn newer_bucket_version_drops_stale_boundaries() {
  let mut cache = LocalRegionCache::new(8);
  let mut meta = region(1, b"a", b"z");
  meta.bucket = Some(BucketMeta {
    version: 3,
    key_li: vec![b"a".to_vec(), b"m".to_vec(), b"z".to_vec()],
  });
  cache.insert(meta);
  // The same version keeps the boundaries that belong to it.
  cache.advance_bucket_version(1, 3);
  assert!(
    cache.by_id(1).expect("resident region").bucket.is_some(),
    "a matching version must keep its boundaries"
  );
  // A newer version without new boundaries must drop the stale split points
  // instead of routing every key through an obsolete bucket layout.
  cache.advance_bucket_version(1, 4);
  assert!(
    cache.by_id(1).expect("resident region").bucket.is_none(),
    "a superseded version must not keep its stale boundaries"
  );
}

/// TSO source that reports its own drop, proving the batch state is freed.
struct DropSource {
  dropped: Rc<Cell<bool>>,
}

impl TsoSource for DropSource {
  async fn tso_batch(&self, count: u32) -> KvResult<TsoAlloc> {
    Ok(TsoAlloc {
      physical: 1,
      logical_end: u64::from(count),
      suffix_bit: 0,
    })
  }
}

impl Drop for DropSource {
  fn drop(&mut self) {
    self.dropped.set(true);
  }
}

#[test]
fn tso_batcher_releases_its_state_when_every_clone_drops() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let dropped = Rc::new(Cell::new(false));
    let batcher = TsoBatcher::new(DropSource {
      dropped: Rc::clone(&dropped),
    });
    let clone = batcher.clone();
    let first = clone.tso().await?;
    assert!(first > 0);
    drop(batcher);
    assert!(!dropped.get(), "a live clone still owns the batch state");
    drop(clone);
    // The resident drainer only holds a weak reference, so the state is freed
    // as soon as the last batcher clone is gone; a few turns let the task park.
    for _ in 0..8 {
      yield_now().await;
    }
    assert!(
      dropped.get(),
      "the resident drainer must not keep the batch state alive"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

fn assert_same_rc(cache: &LocalRegionCache, id: u64) -> Rc<RegionMeta> {
  let by_id = cache.by_id(id).expect("cached region");
  let listed = cache
    .region_li()
    .into_iter()
    .find(|meta| meta.id == id)
    .expect("listed region");
  assert!(
    Rc::ptr_eq(&by_id, &listed),
    "map and by_id must share one Rc for region {id}"
  );
  by_id
}

#[test]
fn merged_region_moves_start_key_and_invalidate_leaves_no_orphan() {
  let mut cache = LocalRegionCache::new(8);
  cache.insert(region(1, b"m", b"z"));
  let mut merged = region(1, b"a", b"z");
  merged.epoch.version = 2;
  cache.insert(merged);
  assert_eq!(cache.len(), 1);
  assert_eq!(cache.find(b"a").expect("new start").id, 1);
  assert_eq!(cache.find(b"m").expect("old slot").id, 1);
  cache.invalidate(1);
  assert_eq!(cache.len(), 0);
  assert!(cache.by_id(1).is_none());
  assert!(cache.find(b"a").is_none());
  assert!(cache.region_li().is_empty());
}

#[test]
fn overlap_eviction_keeps_hole_predecessor_and_clears_old_slots() {
  let mut cache = LocalRegionCache::new(8);
  cache.insert(region(1, b"a", b"c"));
  cache.insert(region(2, b"d", b"f"));
  cache.insert(region(3, b"f", b"h"));
  // Filling the [c, d) hole must not evict either neighbour across the gap.
  cache.insert(region(4, b"c", b"d"));
  assert_eq!(cache.len(), 4);
  for id in 1..=4 {
    assert!(cache.by_id(id).is_some());
  }
  let mut merged = region(10, b"b", b"g");
  merged.epoch.version = 2;
  cache.insert(merged);
  assert_eq!(cache.len(), 1);
  for id in 1..=4 {
    assert!(cache.by_id(id).is_none());
  }
  assert_eq!(cache.find(b"b").expect("new region").id, 10);
  assert_eq!(cache.find(b"f").expect("new region").id, 10);
}

#[test]
fn metadata_updates_replace_shared_rc_and_touch_recency() {
  let mut cache = LocalRegionCache::new(2);
  cache.insert(region(1, b"a", b"m"));
  cache.insert(region(2, b"m", b"z"));
  let before = cache.by_id(1).expect("resident");
  let leader = Peer {
    id: 11,
    store_id: 7,
    role: 0,
    is_witness: false,
  };
  cache.set_leader(1, &leader);
  let updated = assert_same_rc(&cache, 1);
  assert!(!Rc::ptr_eq(&before, &updated));
  assert_eq!(updated.store_id, 7);
  assert_eq!(updated.leader.as_ref().map(|peer| peer.store_id), Some(7));

  cache.set_bucket(1, 3, vec![b"a".to_vec(), b"m".to_vec()]);
  let bucket = assert_same_rc(&cache, 1);
  assert_eq!(bucket.bucket.as_ref().map(|bucket| bucket.version), Some(3));
  assert!(!Rc::ptr_eq(&updated, &bucket));

  cache.clear_bucket(1);
  let cleared = assert_same_rc(&cache, 1);
  assert!(cleared.bucket.is_none());
  assert!(!Rc::ptr_eq(&bucket, &cleared));

  cache.set_bucket(1, 3, vec![b"a".to_vec(), b"m".to_vec()]);
  let bumped_before = assert_same_rc(&cache, 1);
  cache.advance_bucket_version(1, 4);
  let bumped = assert_same_rc(&cache, 1);
  assert!(bumped.bucket.is_none());
  assert!(!Rc::ptr_eq(&bumped_before, &bumped));

  // Every metadata update touches region 1, so region 2 is least recent.
  cache.insert(region(3, b"z", b""));
  assert_eq!(cache.len(), 2);
  assert!(cache.by_id(1).is_some());
  assert!(cache.by_id(2).is_none());
}
