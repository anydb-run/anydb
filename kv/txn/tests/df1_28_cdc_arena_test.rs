//! Regression tests for DF1_28 zero-alloc MVCC timestamp summary decoding and 2-alloc CDC arena cache.

use core::cell::{Cell, RefCell};
use std::{
  env,
  error::Error,
  fs,
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine};
use anydb_kv_txn::{
  LsmKvStore, ShardWalCdcCache, decode_mvcc_key, decode_mvcc_ts_only, encode_mvcc_key,
  poll_shard_cdc_cached,
};
use anydb_mock_kv::MockWallClock;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{CdcCursor, CdcOp, KvStore, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio::{PlatDriver, buf::io_align, try_current_driver};
use hio_cache::RegionCfg;
use hlc_clock::{HlcClock, HlcTs};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

thread_local! {
  static DIR_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn next_dir(tag: &str) -> PathBuf {
  let seq = DIR_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-df128-{tag}-{}-{nonce}-{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

async fn open_sync_wal_lsm(
  dir: &Path,
  obj: MemObjStore,
) -> TestResult<LsmEngine<MemObjStore, PlatDriver>> {
  let driver = try_current_driver().ok_or("missing active hio driver")?;
  let disk = open_region_cache(driver, RegionCfg::new(dir, 2, 4 * io_align() as u64)).await?;
  let cache = HybridCache::new(512 * 1024, disk);
  let mut cfg = LsmCfg::mvcc(0, Epoch(1));
  cfg.durability = DurabilityMode::SyncWal;
  Ok(LsmEngine::open(cfg, obj, cache).await?)
}

#[test]
fn df1_28_decode_mvcc_ts_only_matches_decode_mvcc_key_and_rejects_malformed() {
  for i in 0..10_000_u32 {
    let key = if i % 5 == 0 {
      format!("k\x00mid\x00{i:05}").into_bytes()
    } else if i % 7 == 0 {
      Vec::new()
    } else {
      format!("row:{i:05}").into_bytes()
    };
    let ts = HlcTs::new(10_000 + u64::from(i), i);
    let encoded = encode_mvcc_key(&key, ts);
    assert_eq!(decode_mvcc_ts_only(&encoded), Some(ts));
    assert_eq!(
      decode_mvcc_key(&encoded).map(|(_, parsed)| parsed),
      Some(ts)
    );
  }

  let sample = encode_mvcc_key(b"a\x00b", HlcTs::new(42, 7));
  assert_eq!(decode_mvcc_ts_only(&sample[..sample.len() - 1]), None);
  assert_eq!(
    decode_mvcc_ts_only(&[0x00, 0x01, 0x00, 0x01, 0x00, 0x01, 0x00, 0x01]),
    None
  );
  let mut bad_kind = encode_mvcc_key(b"ab", HlcTs::new(9, 1));
  if let Some(last) = bad_kind.last_mut() {
    *last = 0xFF;
  }
  assert_eq!(decode_mvcc_ts_only(&bad_kind), None);
  assert_eq!(decode_mvcc_key(&bad_kind), None);
}

#[hio::test]
async fn df1_28_cached_decoded_seg_packs_16k_events_into_two_arena_allocs() -> TestResult {
  let dir = next_dir("arena-16k");
  let obj = MemObjStore::new();
  let eng = open_sync_wal_lsm(&dir, obj).await?;
  let clock = HlcClock::new(MockWallClock::new(5_000), 500)?;
  let store = LsmKvStore::new(clock, vec![eng.clone()], 1)?;
  let fences = [ShardFence::new(ShardId(0), NodeId(1), Epoch(1))];

  let total_events = 16_384_usize;
  let mut items = Vec::with_capacity(total_events);
  let mut expected_arena_bytes = 0_usize;
  for i in 0..total_events {
    let key = if i % 11 == 0 {
      format!("e\x00{i:05}").into_bytes()
    } else {
      format!("e_{i:05}").into_bytes()
    };
    expected_arena_bytes += key.len();
    let op = if i % 9 == 0 {
      WriteOp::Delete
    } else {
      let val = format!("v{i:04}").into_bytes();
      expected_arena_bytes += val.len();
      WriteOp::Put(val)
    };
    items.push(WriteItem {
      key,
      op,
      cond: WriteCond::None,
    });
  }

  let batch_ts = store.write_batch(&fences, &items, None).await?;
  let cache = RefCell::new(ShardWalCdcCache::new());

  let page1 = poll_shard_cdc_cached(&eng, &cache, CdcCursor::ZERO, 128, false)
    .await
    .map_err(|e| format!("poll_shard_cdc_cached page1: {e:?}"))?;
  assert_eq!(page1.page.event_li.len(), 128);
  assert!(page1.page.has_more);

  let (first_seq, last_seq, min_ts, max_ts) = cache
    .borrow()
    .seg_summary(1)
    .ok_or("missing cached segment summary")?;
  assert_eq!(first_seq, 1);
  assert_eq!(last_seq, 1);
  assert_eq!(min_ts, Some(batch_ts));
  assert_eq!(max_ts, Some(batch_ts));

  let (event_cnt, arena_bytes, heap_alloc_cnt) = cache
    .borrow()
    .decoded_seg_alloc_stats(1)
    .ok_or("missing cached decoded segment arena")?;
  assert_eq!(event_cnt, total_events);
  assert_eq!(arena_bytes, expected_arena_bytes);
  assert!(heap_alloc_cnt <= 2);

  // Verify cache-hit pagination reconstructs keys, puts, and delete tombstones in order.
  let page2 = poll_shard_cdc_cached(&eng, &cache, page1.page.next_cursor, 128, false)
    .await
    .map_err(|e| format!("poll_shard_cdc_cached page2: {e:?}"))?;
  assert_eq!(page2.page.event_li.len(), 128);
  assert!(page2.page.has_more);
  assert!(
    page2
      .page
      .event_li
      .iter()
      .any(|ev| ev.op == CdcOp::Delete && ev.val.is_none())
  );
  assert!(
    page2
      .page
      .event_li
      .iter()
      .any(|ev| ev.op == CdcOp::Put && ev.val.is_some())
  );
  assert!(page2.page.event_li.windows(2).all(|w| w[0].key < w[1].key));

  let _ = fs::remove_dir_all(&dir);
  Ok(())
}
