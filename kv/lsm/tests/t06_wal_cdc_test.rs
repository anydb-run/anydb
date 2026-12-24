use core::{future::Future, pin::pin, task::{Context, Poll, Waker}};
use std::{
  env, fs,
  path::PathBuf,
  process,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_format::{MIN_BLOCK_SIZE, WalOp};
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, wal_key_str};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_type::Epoch;
use hio::PlatDriver;
use hio_cache::RegionCfg;

async fn open_lsm(
  tag: &str,
  shard_id: u64,
  epoch: u64,
  durability: DurabilityMode,
  obj: MemObjStore,
) -> (PathBuf, LsmEngine<MemObjStore, PlatDriver>) {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-lsm-t06-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  let driver = hio::try_current_driver().expect("active hio driver");
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 16 * 1024))
    .await
    .unwrap();
  let cache = HybridCache::new(512 * 1024, disk, obj.clone());
  let mut cfg = LsmCfg::new(shard_id, Epoch(epoch));
  cfg.block_size_byte = MIN_BLOCK_SIZE;
  cfg.durability = durability;
  let lsm = LsmEngine::open(cfg, obj, cache).await.unwrap();
  (dir, lsm)
}

#[hio::test]
async fn t06_wal_read_window_merges_persisted_and_pending_without_dups() {
  let obj = MemObjStore::new();
  let (dir1, e1) = open_lsm("mix", 1, 1, DurabilityMode::AsyncBatch, obj.clone()).await;

  e1.put(b"k1".to_vec(), b"v1".to_vec()).await.unwrap();
  e1.put(b"k2".to_vec(), b"v2".to_vec()).await.unwrap();
  assert!(e1.flush_wal().await.unwrap().is_some());

  // Leave seq 3 in pending_wal without flushing to ObjStore yet.
  e1.put(b"k3".to_vec(), b"v3".to_vec()).await.unwrap();

  let win = e1.read_wal_window(0).await.unwrap();
  assert!(!win.has_prefix_gap);
  assert_eq!(win.min_retained_seq, 1);
  let seqs: Vec<u64> = win.record_li.iter().map(|r| r.seq).collect();
  assert_eq!(seqs, vec![1, 2, 3]);

  // After close + reopen, all 3 records remain readable cleanly from disk.
  e1.close().await.unwrap();
  let (dir2, e2) = open_lsm("mix2", 1, 2, DurabilityMode::SyncWal, obj).await;
  let win2 = e2.read_wal_window(0).await.unwrap();
  assert!(!win2.has_prefix_gap);
  assert_eq!(win2.record_li.iter().map(|r| r.seq).collect::<Vec<_>>(), vec![1, 2, 3]);

  let _ = fs::remove_dir_all(dir1);
  let _ = fs::remove_dir_all(dir2);
}

#[hio::test]
async fn t06_truncate_wal_before_persists_low_watermark_and_restarts() {
  let obj = MemObjStore::new();
  let (dir1, e1) = open_lsm("wm1", 2, 1, DurabilityMode::SyncWal, obj.clone()).await;
  for i in 1..=6_u32 {
    e1.write_batch(
      vec![WalOp::put(format!("k:{i}").into_bytes(), vec![i as u8])],
      Some(DurabilityMode::SyncWal),
    )
    .await
    .unwrap();
  }

  // Truncate seq < 4: persists Manifest.low_watermark_seq = 4 and removes wal/1..=3.
  let deleted = e1.truncate_wal_before(4).await.unwrap();
  assert_eq!(deleted, 3);
  assert_eq!(e1.low_watermark_seq(), 4);
  assert_eq!(e1.manifest_snapshot().low_watermark_seq, 4);
  for seq in 1..=3 {
    let k = ObjKey::parse(&wal_key_str(2, seq)).unwrap();
    assert!(obj.head(&k).await.is_err(), "wal/{seq} must be deleted");
  }
  for seq in 4..=6 {
    let k = ObjKey::parse(&wal_key_str(2, seq)).unwrap();
    assert!(obj.head(&k).await.is_ok(), "wal/{seq} must be retained");
  }

  e1.close().await.unwrap();
  let (dir2, e2) = open_lsm("wm2", 2, 2, DurabilityMode::SyncWal, obj).await;
  assert_eq!(e2.low_watermark_seq(), 4);
  let win = e2.read_wal_window(0).await.unwrap();
  assert!(win.has_prefix_gap);
  assert_eq!(win.min_retained_seq, 4);
  assert_eq!(win.record_li.iter().map(|r| r.seq).collect::<Vec<_>>(), vec![4, 5, 6]);
  assert_eq!(e2.get(b"k:1").await.unwrap(), Some(vec![1]));

  let _ = fs::remove_dir_all(dir1);
  let _ = fs::remove_dir_all(dir2);
}

#[hio::test]
async fn t06_in_flight_commit_ts_guard_tracks_min_and_drops_on_cancel() {
  let obj = MemObjStore::new();
  let (dir, e) = open_lsm("guard", 3, 1, DurabilityMode::SyncWal, obj).await;
  assert_eq!(e.min_in_flight_commit_ts(), None);

  let g1 = e.begin_commit_ts(200, 1);
  let g2 = e.begin_commit_ts(100, 5);
  assert_eq!(e.min_in_flight_commit_ts(), Some((100, 5)));
  drop(g2);
  assert_eq!(e.min_in_flight_commit_ts(), Some((200, 1)));

  // Cancelling a future holding a CommitTsGuard never leaks.
  {
    let eng = e.clone();
    let fut = async move {
      let _g3 = eng.begin_commit_ts(50, 0);
      core::future::pending::<()>().await;
    };
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut pinned = pin!(fut);
    assert_eq!(pinned.as_mut().poll(&mut cx), Poll::Pending);
    assert_eq!(e.min_in_flight_commit_ts(), Some((50, 0)));
  }
  assert_eq!(e.min_in_flight_commit_ts(), Some((200, 1)));
  drop(g1);
  assert_eq!(e.min_in_flight_commit_ts(), None);

  let _ = fs::remove_dir_all(dir);
}
