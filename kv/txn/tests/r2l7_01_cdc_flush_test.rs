//! End-to-end CDC verification for R2L7_01 across AsyncBatch writes, flush, and reopen.

use core::cell::RefCell;
use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_format::WalOp;
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine};
use anydb_kv_txn::{ShardWalCdcCache, encode_mvcc_key, encode_mvcc_val, poll_shard_cdc_cached};
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::{CdcCursor, CdcEvent, CdcOp, WriteOp};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, buf::io_align};
use hio_cache::RegionCfg;
use hlc_clock::HlcTs;

fn next_dir(tag: &str) -> PathBuf {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-txn-r2l7-01-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

async fn open_async_lsm(
  dir: &Path,
  shard_id: u64,
  epoch: u64,
  obj: MemObjStore,
  memtable_max_byte: usize,
  max_imm_layers: usize,
) -> LsmEngine<MemObjStore, PlatDriver> {
  let driver = hio::try_current_driver().expect("active hio driver");
  let disk = open_region_cache(driver, RegionCfg::new(dir, 2, 4 * io_align() as u64))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk);
  let mut cfg = LsmCfg::mvcc(shard_id, Epoch(epoch));
  cfg.durability = DurabilityMode::AsyncBatch;
  cfg.memtable_max_byte = memtable_max_byte;
  cfg.max_imm_layers = max_imm_layers;
  LsmEngine::open(cfg, obj, cache).await.unwrap()
}

type ExpectedEntry = (Vec<u8>, HlcTs, Vec<u8>);

async fn write_async_mvcc_range(
  eng: &LsmEngine<MemObjStore, PlatDriver>,
  start_seq: u64,
  end_seq: u64,
  val_len: usize,
) -> Vec<ExpectedEntry> {
  let mut expected = Vec::with_capacity((end_seq - start_seq + 1) as usize);
  for seq in start_seq..=end_seq {
    let user_key = format!("r2l7:{seq:04}").into_bytes();
    let ts = HlcTs::new(1_000 + seq, 0);
    let val = vec![(seq & 0xff) as u8; val_len];
    let mvcc_key = encode_mvcc_key(&user_key, ts);
    let mvcc_val = encode_mvcc_val(&WriteOp::Put(val.clone()));
    let got_seq = eng
      .write_batch(vec![WalOp::put(mvcc_key, mvcc_val)], None)
      .await
      .unwrap();
    assert_eq!(got_seq, seq);
    expected.push((user_key, ts, val));
  }
  expected
}

fn assert_cdc_matches(events: &[CdcEvent], expected: &[ExpectedEntry]) {
  assert_eq!(events.len(), expected.len());
  for (ev, (key, ts, val)) in events.iter().zip(expected.iter()) {
    assert_eq!(ev.op, CdcOp::Put);
    assert_eq!(ev.commit_ts, *ts);
    assert_eq!(&ev.key, key);
    assert_eq!(ev.val.as_ref(), Some(val));
  }
}

#[hio::test]
async fn r2l7_01_poll_shard_cdc_cached_survives_async_batch_flush_without_gap() {
  let obj = MemObjStore::new();
  let dir1 = next_dir("manual-1");
  let eng1 = open_async_lsm(&dir1, 41, 1, obj.clone(), 64 * 1024, 4).await;

  let mut expected = write_async_mvcc_range(&eng1, 1, 5, 16).await;
  assert_eq!(eng1.flush_wal().await.unwrap(), Some(5));

  // Keep 6..=10 only in pending_wal and trigger LsmEngine::flush() directly.
  expected.extend(write_async_mvcc_range(&eng1, 6, 10, 16).await);
  let sst = eng1
    .flush()
    .await
    .unwrap()
    .expect("flush must persist an SST for pending AsyncBatch writes");
  assert_eq!(sst.entry_cnt, 10);
  assert!(eng1.manifest_snapshot().wal_flushed_seq >= 10);

  let cdc_cache = RefCell::new(ShardWalCdcCache::new());
  let p1 = poll_shard_cdc_cached(&eng1, &cdc_cache, CdcCursor::ZERO, 64, false)
    .await
    .unwrap();
  assert!(!p1.page.has_more);
  assert_cdc_matches(&p1.page.event_li, &expected[..10]);

  // Write 11..=15 and flush WAL; incremental CDC poll must observe 11..=15 with zero gap.
  expected.extend(write_async_mvcc_range(&eng1, 11, 15, 16).await);
  assert_eq!(eng1.flush_wal().await.unwrap(), Some(15));

  let p2 = poll_shard_cdc_cached(&eng1, &cdc_cache, p1.page.next_cursor, 64, false)
    .await
    .unwrap();
  assert!(!p2.page.has_more);
  assert_cdc_matches(&p2.page.event_li, &expected[10..]);

  let fresh_cache = RefCell::new(ShardWalCdcCache::new());
  let full = poll_shard_cdc_cached(&eng1, &fresh_cache, CdcCursor::ZERO, 64, false)
    .await
    .unwrap();
  assert!(!full.page.has_more);
  assert_cdc_matches(&full.page.event_li, &expected);
  assert!(!eng1.list_wal_window_meta().await.unwrap().has_prefix_gap);

  eng1.close().await.unwrap();

  let dir2 = next_dir("manual-2");
  let eng2 = open_async_lsm(&dir2, 41, 2, obj, 64 * 1024, 4).await;
  let reopen_cache = RefCell::new(ShardWalCdcCache::new());
  let reopened = poll_shard_cdc_cached(&eng2, &reopen_cache, CdcCursor::ZERO, 64, false)
    .await
    .unwrap();
  assert!(!reopened.page.has_more);
  assert_cdc_matches(&reopened.page.event_li, &expected);

  let _ = fs::remove_dir_all(dir1);
  let _ = fs::remove_dir_all(dir2);
}

#[hio::test]
async fn r2l7_01_poll_shard_cdc_cached_survives_backpressure_auto_flush() {
  let obj = MemObjStore::new();
  let dir = next_dir("backpressure");
  let eng = open_async_lsm(&dir, 42, 1, obj, 256, 1).await;

  let expected = write_async_mvcc_range(&eng, 1, 20, 160).await;
  assert!(eng.manifest_snapshot().wal_flushed_seq > 1);
  let _ = eng.flush_wal().await.unwrap();
  assert!(!eng.list_wal_window_meta().await.unwrap().has_prefix_gap);

  let cdc_cache = RefCell::new(ShardWalCdcCache::new());
  let page = poll_shard_cdc_cached(&eng, &cdc_cache, CdcCursor::ZERO, 64, false)
    .await
    .unwrap();
  assert!(!page.page.has_more);
  assert_cdc_matches(&page.page.event_li, &expected);

  eng.close().await.unwrap();
  let _ = fs::remove_dir_all(dir);
}
