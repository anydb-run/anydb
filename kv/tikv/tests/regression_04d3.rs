//! Regressions for the TiKV 9 stateless ACID and routing hardening.

use std::{error, slice::from_ref};

use anydb_base::TimeoutBudget;
use anydb_kv::{
  FlushedKeySet, GcState, LocalRegionCache, MockCluster, MockTxn, RESOLVED_LOCK_CACHE_CAP,
  ReadMode, ResolveOutcome, ResolvedLockCache, ResolvedWatermark, TxnCfg, TxnMode,
};
use anydb_kv_proto::metapb;
use anydb_tuple::encode_i64;
use hio::{MockRuntime, Runtime};

type TestResult = Result<(), Box<dyn error::Error>>;

fn row_key(table: i64, handle: &[u8]) -> Vec<u8> {
  let mut key = vec![b't'];
  key.extend_from_slice(&encode_i64(table));
  key.extend_from_slice(b"_r");
  key.extend_from_slice(handle);
  key
}

fn region(id: u64, start: &[u8], end: &[u8], version: u64) -> anydb_kv::RegionMeta {
  let region = metapb::Region {
    id,
    start_key: start.to_vec(),
    end_key: end.to_vec(),
    region_epoch: Some(metapb::RegionEpoch {
      conf_ver: 1,
      version,
    }),
    peer_li: Vec::new(),
    encryption_meta: Vec::new(),
    is_in_flashback: false,
    flashback_start_ts: 0,
  };
  anydb_kv::RegionMeta::from_pd(&region, None)
}

#[test]
fn flushed_key_set_deduplicates_without_losing_order() {
  let mut set = FlushedKeySet::new();
  set.insert(b"a".to_vec());
  set.insert(b"b".to_vec());
  set.insert(b"a".to_vec());
  assert_eq!(set.len(), 2);
  let key_li: Vec<&[u8]> = set.iter().map(Vec::as_slice).collect();
  assert_eq!(key_li, vec![b"a".as_slice(), b"b".as_slice()]);
  assert!(set.contains(b"a"));
  assert!(!set.contains(b"c"));
}

#[test]
fn resolved_lock_cache_is_bounded() {
  let mut cache = ResolvedLockCache::new();
  for start_ts in 0..(RESOLVED_LOCK_CACHE_CAP as u64 + 32) {
    cache.insert(start_ts, ResolveOutcome::RolledBack);
  }
  assert_eq!(cache.len(), RESOLVED_LOCK_CACHE_CAP);
  // The oldest entries were evicted, the newest survive.
  assert!(cache.get(0).is_none());
  assert!(cache.get(RESOLVED_LOCK_CACHE_CAP as u64 + 31).is_some());
}

#[test]
fn region_cache_removes_ghost_start_and_rejects_older_epoch() {
  let mut cache = LocalRegionCache::new(16);
  cache.insert(region(1, b"m", b"z", 2));
  // A merge expands region 1 leftward; the old start key must not linger.
  cache.insert(region(1, b"a", b"z", 3));
  assert_eq!(cache.len(), 1);
  let meta = cache.find(b"b").expect("merged region");
  assert_eq!(meta.id, 1);
  assert_eq!(meta.start_key, b"a");
  // A delayed response with an older epoch must not regress the entry.
  cache.insert(region(1, b"m", b"z", 1));
  let meta = cache.find(b"b").expect("region after stale insert");
  assert_eq!(meta.start_key, b"a");
}

#[test]
fn resolved_watermark_drops_retired_regions() {
  let mut watermark = ResolvedWatermark::new();
  watermark.observe(1, 10);
  watermark.observe(2, 20);
  assert_eq!(watermark.min_resolved(), Some(10));
  watermark.retain(&[2]);
  assert_eq!(watermark.min_resolved(), Some(20));
  assert_eq!(watermark.len(), 1);
}

#[test]
fn read_only_primary_commit_does_not_leave_a_lock() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let primary = row_key(1024, b"primary");
    let written = row_key(1024, b"written");
    let mut txn = MockTxn::begin(
      cluster.clone(),
      codec.clone(),
      TxnCfg {
        mode: TxnMode::Pessimistic,
        read_mode: ReadMode::Leader,
        ..TxnCfg::new()
      },
      TimeoutBudget::empty(),
    )
    .await?;
    txn.ensure_primary(&primary);
    txn.lock(from_ref(&primary), false).await?;
    txn.put(&written, b"value")?;
    txn.commit().await?;
    assert_eq!(cluster.lock_cnt(), 0);
    assert!(cluster.commit_ts_for(txn.start_ts()).is_some());
    assert_eq!(
      cluster.get_value(&codec.pack_key(&written), u64::MAX),
      Some(b"value".to_vec())
    );
    Ok::<(), anydb_kv::KvError>(())
  })?;
  Ok(())
}

#[test]
fn mock_runtime_is_usable_for_gc_state() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let state: GcState = anydb_kv::GcPd::get_gc_state(&cluster, 1).await?;
    assert_eq!(state.txn_safe_point, 0);
    assert!(state.barrier_li.is_empty());
    Ok::<(), anydb_kv::KvError>(())
  })?;
  Ok(())
}
