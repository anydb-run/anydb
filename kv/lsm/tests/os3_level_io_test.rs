use core::cell::RefCell;
use std::{collections::BTreeSet, rc::Rc, time::Duration};

use anydb_kv_format::{EntryKind, FilterKeyDomain, Manifest, SstBuilder, SstMeta, encode_manifest};
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, LsmErr};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::{Either, PlatDriver, select, spawn_local, time::sleep, yield_now};
use hio_sync::Notify;

#[derive(Default, Clone)]
struct RpcCounters {
  head_calls: usize,
  get_calls: usize,
  range_read_keys: BTreeSet<String>,
  list_page_calls: usize,
  delete_calls: usize,
  sst_puts: usize,
  wal_put_sizes: Vec<usize>,
  get_keys: Vec<String>,
  pause_delete_key: Option<String>,
  pause_wal_put: bool,
  inject_delete_err: bool,
  put_delay_ms: u64,
}

#[derive(Default)]
struct TrackingHooks {
  delete_entered: Notify,
  delete_release: Notify,
  wal_put_entered: Notify,
  wal_put_release: Notify,
}

#[derive(Clone, Default)]
struct TrackingObj {
  inner: MemObjStore,
  stats: Rc<RefCell<RpcCounters>>,
  hooks: Rc<TrackingHooks>,
}

impl TrackingObj {
  fn reset_counters(&self) {
    let mut s = self.stats.borrow_mut();
    s.head_calls = 0;
    s.get_calls = 0;
    s.range_read_keys.clear();
    s.list_page_calls = 0;
    s.delete_calls = 0;
    s.sst_puts = 0;
    s.wal_put_sizes.clear();
    s.get_keys.clear();
  }

  fn snapshot(&self) -> RpcCounters {
    self.stats.borrow().clone()
  }
}

impl ObjStore for TrackingObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let delay = self.stats.borrow().put_delay_ms;
    if delay > 0 {
      sleep(Duration::from_millis(delay)).await;
    }
    let pause = key.as_str().contains("/wal/") && {
      let s = self.stats.borrow();
      s.pause_wal_put
    };
    if pause {
      self.hooks.wal_put_entered.notify_one();
      self.hooks.wal_put_release.notified().await;
    }
    let meta = self.inner.put(key, data, cond).await?;
    let mut s = self.stats.borrow_mut();
    if key.as_str().contains("/sst/") {
      s.sst_puts += 1;
    } else if key.as_str().contains("/wal/") {
      s.wal_put_sizes.push(data.len());
    }
    Ok(meta)
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    {
      let mut s = self.stats.borrow_mut();
      s.get_calls += 1;
      s.get_keys.push(key.as_str().to_owned());
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self
      .stats
      .borrow_mut()
      .range_read_keys
      .insert(key.as_str().to_owned());
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.stats.borrow_mut().head_calls += 1;
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    let fail = {
      let mut s = self.stats.borrow_mut();
      s.delete_calls += 1;
      s.inject_delete_err
    };
    if fail {
      return Err(ObjErr::Backend(Box::from("injected delete failure")));
    }
    let pause = {
      let mut s = self.stats.borrow_mut();
      if s.pause_delete_key.as_deref() == Some(key.as_str()) {
        s.pause_delete_key.take();
        true
      } else {
        false
      }
    };
    if pause {
      self.hooks.delete_entered.notify_one();
      self.hooks.delete_release.notified().await;
    }
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.stats.borrow_mut().list_page_calls += 1;
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for TrackingObj {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let delay = self.stats.borrow().put_delay_ms;
    if delay > 0 {
      sleep(Duration::from_millis(delay)).await;
    }
    let key_str = init.key.as_str().to_owned();
    let meta = self.inner.put_stream(init, next_chunk).await?;
    let mut s = self.stats.borrow_mut();
    if key_str.contains("/sst/") {
      s.sst_puts += 1;
    } else if key_str.contains("/wal/") {
      s.wal_put_sizes.push(meta.size_byte as usize);
    }
    Ok(meta)
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

async fn open_tracking(
  shard_id: u64,
  epoch: u64,
  obj: TrackingObj,
  mut cfg: LsmCfg,
) -> LsmEngine<TrackingObj, PlatDriver, MockHybridCache> {
  cfg.shard_id = shard_id;
  cfg.epoch = Epoch(epoch);
  cfg.scope = format!("shard:{shard_id}").into_boxed_str();
  cfg.durability = DurabilityMode::AsyncBatch;
  let cache = MockHybridCache::new(MockCacheCfg::default());
  LsmEngine::open_with_cache(cfg, obj, cache).await.unwrap()
}

#[hio::test]
async fn os3_01_l0_overwrite_and_tombstone_beat_compacted_l1_in_get_and_scan() {
  let obj = TrackingObj::default();
  let eng = open_tracking(31, 1, obj.clone(), LsmCfg::new(31, Epoch(1))).await;

  eng.put(b"k".to_vec(), b"v1".to_vec()).await.unwrap();
  eng.put(b"m".to_vec(), b"mv1".to_vec()).await.unwrap();
  let s1 = eng.flush().await.unwrap().unwrap();

  eng.put(b"k".to_vec(), b"v2".to_vec()).await.unwrap();
  eng.put(b"m".to_vec(), b"mv2".to_vec()).await.unwrap();
  let s2 = eng.flush().await.unwrap().unwrap();

  // Newer L0 sst_3 overwrites `k` to v3 and tombstones `m` BEFORE L1 compaction meta appends to tail.
  eng.put(b"k".to_vec(), b"v3".to_vec()).await.unwrap();
  eng.delete(b"m".to_vec()).await.unwrap();
  eng.put(b"z".to_vec(), b"z_live".to_vec()).await.unwrap();
  let s3 = eng.flush().await.unwrap().unwrap();
  assert_eq!(s1.sst_id, 1);
  assert_eq!(s2.sst_id, 2);
  assert_eq!(s3.sst_id, 3);

  // Build compacted L1 SST covering s1 + s2 stale values (`v2`, `mv2`).
  let mut b = SstBuilder::new(4096).with_level(1).unwrap();
  b.push(b"k", EntryKind::Put, b"v2").unwrap();
  b.push(b"m", EntryKind::Put, b"mv2").unwrap();
  let built = b.finish().unwrap();
  let l1_id = eng.manifest_snapshot().next_sst_id;
  let l1_key = ObjKey::parse(&format!("shard/31/sst/{l1_id:020}")).unwrap();
  obj
    .put(&l1_key, &built.bytes, PutCond::fence("shard:31", Epoch(1)))
    .await
    .unwrap();
  let l1_meta = SstMeta::new(
    l1_id,
    1,
    (built.min_key, built.max_key),
    built.bytes.len() as u64,
    built.entry_cnt,
    FilterKeyDomain::FullKey,
  );
  eng
    .publish_compaction(&[s1.sst_id, s2.sst_id], vec![l1_meta])
    .await
    .unwrap();

  // Verify L0 sst_3 strictly shadows appended L1 sst_4 across point get, forward scan, and reverse scan.
  assert_eq!(eng.get(b"k").await.unwrap(), Some(b"v3".to_vec()));
  assert_eq!(eng.get(b"m").await.unwrap(), None);
  let fwd = eng.scan(b"", b"", false, 16).await.unwrap();
  assert_eq!(
    fwd,
    vec![
      (b"k".to_vec(), b"v3".to_vec()),
      (b"z".to_vec(), b"z_live".to_vec()),
    ]
  );
  let rev = eng.scan(b"", b"", true, 16).await.unwrap();
  assert_eq!(
    rev,
    vec![
      (b"z".to_vec(), b"z_live".to_vec()),
      (b"k".to_vec(), b"v3".to_vec()),
    ]
  );

  // Verify reopening from Manifest preserves identical hierarchical level ordering.
  let reopened = open_tracking(31, 2, obj, LsmCfg::new(31, Epoch(2))).await;
  assert_eq!(reopened.get(b"k").await.unwrap(), Some(b"v3".to_vec()));
  assert_eq!(reopened.get(b"m").await.unwrap(), None);
  assert_eq!(
    reopened.scan(b"", b"", false, 16).await.unwrap(),
    vec![
      (b"k".to_vec(), b"v3".to_vec()),
      (b"z".to_vec(), b"z_live".to_vec()),
    ]
  );
}

#[hio::test]
async fn os3_01_l1_non_overlapping_binary_search_touches_at_most_one_sst() {
  let obj = TrackingObj::default();
  let mut sst_li = Vec::with_capacity(256);
  for i in 0_u64..256 {
    let id = i + 1;
    let key = format!("key_{i:04}").into_bytes();
    let val = format!("val_{i:04}").into_bytes();
    let mut b = SstBuilder::new(4096).with_level(1).unwrap();
    b.push(&key, EntryKind::Put, &val).unwrap();
    let built = b.finish().unwrap();
    let sst_key = ObjKey::parse(&format!("shard/32/sst/{id:020}")).unwrap();
    obj
      .put(&sst_key, &built.bytes, PutCond::fence("shard:32", Epoch(1)))
      .await
      .unwrap();
    sst_li.push(SstMeta::new(
      id,
      1,
      (built.min_key, built.max_key),
      built.bytes.len() as u64,
      built.entry_cnt,
      FilterKeyDomain::FullKey,
    ));
  }
  let manifest = Manifest {
    shard_id: 32,
    epoch: 1,
    edit_seq: 1,
    next_sst_id: 257,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    sst_li,
    checkpoints: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  let m_bytes = encode_manifest(&manifest).unwrap();
  let m_key = ObjKey::parse("shard/32/manifest").unwrap();
  obj
    .put(&m_key, &m_bytes, PutCond::fence("shard:32", Epoch(1)))
    .await
    .unwrap();

  let eng = open_tracking(32, 2, obj.clone(), LsmCfg::new(32, Epoch(2))).await;
  obj.reset_counters();

  let got = eng.get(b"key_0137").await.unwrap();
  assert_eq!(got, Some(b"val_0137".to_vec()));
  let stats_hit = obj.snapshot();
  assert_eq!(stats_hit.range_read_keys.len(), 1);
  assert!(
    stats_hit
      .range_read_keys
      .contains("shard/32/sst/00000000000000000138")
  );

  // Gap lookup between two adjacent SST ranges should touch 0 SST objects.
  obj.reset_counters();
  assert_eq!(eng.get(b"key_0137_gap").await.unwrap(), None);
  assert_eq!(obj.snapshot().range_read_keys.len(), 0);
}

#[hio::test]
async fn os3_04_takeover_replays_old_epoch_edits_and_fences_stale_epoch() {
  let obj = TrackingObj::default();
  let mut cfg1 = LsmCfg::new(33, Epoch(1));
  cfg1.manifest_checkpoint_interval = 2;
  {
    let eng1 = open_tracking(33, 1, obj.clone(), cfg1).await;
    eng1.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();
    let _ = eng1.flush().await.unwrap();
    eng1.put(b"b".to_vec(), b"2".to_vec()).await.unwrap();
    let _ = eng1.flush().await.unwrap(); // checkpoint edit_seq=2 at epoch=1
    eng1.put(b"c".to_vec(), b"3".to_vec()).await.unwrap();
    let _ = eng1.flush().await.unwrap(); // unfolded edit_seq=3 at epoch=1
  }

  let mut cfg2 = LsmCfg::new(33, Epoch(2));
  cfg2.manifest_checkpoint_interval = 2;
  let eng2 = open_tracking(33, 2, obj.clone(), cfg2).await;
  assert_eq!(eng2.manifest_snapshot().epoch, 2);
  assert_eq!(eng2.get(b"a").await.unwrap(), Some(b"1".to_vec()));
  assert_eq!(eng2.get(b"b").await.unwrap(), Some(b"2".to_vec()));
  assert_eq!(eng2.get(b"c").await.unwrap(), Some(b"3".to_vec()));

  // Persist an edit at epoch=2 and verify stale epoch=1 reopen is rejected cleanly.
  eng2.put(b"d".to_vec(), b"4".to_vec()).await.unwrap();
  let _ = eng2.flush().await.unwrap();

  let mut stale_cfg = LsmCfg::new(33, Epoch(1));
  stale_cfg.scope = Box::from("shard:33");
  let stale_cache = MockHybridCache::new(MockCacheCfg::default());
  let err = LsmEngine::<_, PlatDriver, _>::open_with_cache(stale_cfg, obj, stale_cache).await;
  assert!(matches!(err, Err(LsmErr::Fenced { .. })));
}

#[hio::test]
async fn os3_04_flush_zero_pre_head_and_checkpoint_zero_sync_prune_and_explicit_gc() {
  let obj = TrackingObj::default();
  let mut cfg = LsmCfg::new(34, Epoch(1));
  cfg.manifest_checkpoint_interval = 4;
  let eng = open_tracking(34, 1, obj.clone(), cfg).await;

  eng.put(b"k1".to_vec(), b"v1".to_vec()).await.unwrap();
  obj.reset_counters();
  let _ = eng.flush().await.unwrap().unwrap();
  let s1 = obj.snapshot();
  assert_eq!(s1.head_calls, 0);
  assert_eq!(s1.sst_puts, 1);
  assert_eq!(s1.list_page_calls, 0);
  assert_eq!(s1.delete_calls, 0);

  eng.put(b"k2".to_vec(), b"v2".to_vec()).await.unwrap();
  let _ = eng.flush().await.unwrap().unwrap();
  eng.put(b"k3".to_vec(), b"v3".to_vec()).await.unwrap();
  let _ = eng.flush().await.unwrap().unwrap();

  // Fourth flush reaches manifest_checkpoint_interval=4 without synchronous edit pruning.
  eng.put(b"k4".to_vec(), b"v4".to_vec()).await.unwrap();
  obj.reset_counters();
  let _ = eng.flush().await.unwrap().unwrap();
  let s4 = obj.snapshot();
  assert_eq!(s4.head_calls, 0);
  assert_eq!(s4.sst_puts, 1);
  assert_eq!(s4.list_page_calls, 0);
  assert_eq!(s4.delete_calls, 0);

  // Injecting delete error must propagate through explicit gc_manifest_edits rather than being swallowed.
  obj.stats.borrow_mut().inject_delete_err = true;
  assert!(matches!(eng.gc_manifest_edits().await, Err(LsmErr::Obj(_))));
  obj.stats.borrow_mut().inject_delete_err = false;

  // Explicit GC removes edits 1..=3 covered by the checkpoint.
  let pruned = eng.gc_manifest_edits().await.unwrap();
  assert_eq!(pruned, 3);
  assert_eq!(eng.gc_manifest_edits().await.unwrap(), 0);
}

#[hio::test]
async fn os3_05_truncate_wal_before_uses_at_most_one_get_across_64_segments() {
  let obj = TrackingObj::default();
  let eng = open_tracking(35, 1, obj.clone(), LsmCfg::new(35, Epoch(1))).await;

  for i in 1_u64..=64 {
    let k = format!("k_{i:04}").into_bytes();
    let v = format!("v_{i:04}").into_bytes();
    let seq = eng.put(k, v).await.unwrap();
    assert_eq!(seq, i);
    let _ = eng.flush_wal().await.unwrap();
  }
  while eng.flush().await.unwrap().is_some() {}

  obj.reset_counters();
  let deleted = eng.truncate_wal_before(60).await.unwrap();
  assert_eq!(deleted, 59);

  let s = obj.snapshot();
  assert!(s.get_calls <= 1, "expected <= 1 GET, got {}", s.get_calls);
  assert_eq!(s.delete_calls, 59);
  for i in 1_u64..60 {
    let deleted_key = ObjKey::parse(&format!("shard/35/wal/{i:020}")).unwrap();
    assert!(matches!(
      obj.inner.head(&deleted_key).await,
      Err(ObjErr::NotFound)
    ));
  }
  for i in 60_u64..=64 {
    let kept_key = ObjKey::parse(&format!("shard/35/wal/{i:020}")).unwrap();
    let kept_meta = obj.inner.head(&kept_key).await.unwrap();
    assert!(kept_meta.size_byte > 0, "kept wal/{i} must be non-empty");
  }

  // Also test boundary-spanning segment when a multi-record WAL segment straddles the watermark.
  let obj_b = TrackingObj::default();
  let eng_b = open_tracking(38, 1, obj_b.clone(), LsmCfg::new(38, Epoch(1))).await;
  for i in 1_u64..=10 {
    let k = format!("bk_{i:04}").into_bytes();
    let v = format!("bv_{i:04}").into_bytes();
    eng_b.put(k, v).await.unwrap();
    if i <= 7 || i == 10 {
      let _ = eng_b.flush_wal().await.unwrap();
    }
  }
  // Segments: single-record 1..=7 and multi-record segment 8..=10 (`shard/38/wal/...0008`).
  while eng_b.flush().await.unwrap().is_some() {}
  obj_b.reset_counters();
  let del_b = eng_b.truncate_wal_before(9).await.unwrap();
  assert_eq!(del_b, 7);
  let sb = obj_b.snapshot();
  assert!(
    sb.get_calls <= 1,
    "boundary truncate expected <= 1 GET, got {}",
    sb.get_calls
  );
  let boundary_key = ObjKey::parse("shard/38/wal/00000000000000000008").unwrap();
  let boundary_meta = obj_b.inner.head(&boundary_key).await.unwrap();
  assert!(boundary_meta.size_byte > 0);
}

#[hio::test]
async fn os3_05_async_batch_splits_wal_puts_by_group_max_bytes_and_flushes_in_bg() {
  let obj = TrackingObj::default();
  obj.stats.borrow_mut().put_delay_ms = 2;
  let mut cfg = LsmCfg::new(36, Epoch(1));
  cfg.wal_group_max_bytes = 2048;
  cfg.wal_pending_max_bytes = 128 * 1024;
  let eng = open_tracking(36, 1, obj.clone(), cfg).await;
  eng.enable_bg_wal_flusher();

  let val = vec![b'x'; 256];
  for i in 0_u32..80 {
    let k = format!("bg_k_{i:04}").into_bytes();
    let _ = eng.put(k, val.clone()).await.unwrap();
    if i % 8 == 7 {
      hio::yield_now().await;
    }
  }
  eng.close().await.unwrap();

  let stats = obj.snapshot();
  assert!(
    stats.wal_put_sizes.len() >= 10,
    "expected chunked WAL puts >= 10, got {}",
    stats.wal_put_sizes.len()
  );
  let max_wal_put = stats.wal_put_sizes.iter().copied().max().unwrap_or(0);
  assert!(
    max_wal_put <= 2560,
    "single WAL PUT exceeded bounded group budget: {max_wal_put}"
  );

  let reopened = open_tracking(36, 2, obj, LsmCfg::new(36, Epoch(2))).await;
  for i in 0_u32..80 {
    let k = format!("bg_k_{i:04}").into_bytes();
    assert_eq!(reopened.get(&k).await.unwrap(), Some(val.clone()));
  }

  // Verify default open() automatically enables background WAL flusher for AsyncBatch.
  let obj2 = TrackingObj::default();
  obj2.stats.borrow_mut().put_delay_ms = 2;
  let mut cfg2 = LsmCfg::new(37, Epoch(1));
  cfg2.wal_group_max_bytes = 2048;
  cfg2.wal_pending_max_bytes = 128 * 1024;
  let eng2 = open_tracking(37, 1, obj2.clone(), cfg2).await;
  for i in 0_u32..80 {
    let k = format!("fg_k_{i:04}").into_bytes();
    let _ = eng2.put(k, val.clone()).await.unwrap();
    if i % 8 == 7 {
      hio::yield_now().await;
    }
  }
  for _ in 0..20 {
    if !obj2.snapshot().wal_put_sizes.is_empty() {
      break;
    }
    sleep(Duration::from_millis(5)).await;
  }
  assert!(
    !obj2.snapshot().wal_put_sizes.is_empty(),
    "default AsyncBatch open must flush WAL batches in background before close()"
  );
  eng2.close().await.unwrap();
  let stats2 = obj2.snapshot();
  assert!(stats2.wal_put_sizes.len() >= 10);
  let max2 = stats2.wal_put_sizes.iter().copied().max().unwrap_or(0);
  assert!(max2 <= 2560, "default open WAL PUT exceeded cap: {max2}");
}

#[hio::test]
async fn os3_05_concurrent_truncate_flush_cancel_reopen_and_skip_internal_gets() {
  let mut round_records = Vec::new();
  for round in 0..3_u64 {
    let shard_id = 40 + round * 10;
    let obj = TrackingObj::default();
    let mut cfg = LsmCfg::new(shard_id, Epoch(1));
    cfg.wal_group_max_bytes = 512;
    cfg.wal_pending_max_bytes = 64 * 1024;
    let eng = open_tracking(shard_id, 1, obj.clone(), cfg).await;

    // Seed 1..=57 as single-record WAL segments.
    for i in 1_u64..=57 {
      let k = format!("k_{i:04}").into_bytes();
      let v = format!("v_{i:04}").into_bytes();
      assert_eq!(eng.put(k, v).await.unwrap(), i);
      let _ = eng.flush_wal().await.unwrap();
    }
    // 58..=61 share one boundary-spanning WAL segment (< 512 bytes total).
    for i in 58_u64..=61 {
      let k = format!("k_{i:04}").into_bytes();
      let v = format!("v_{i:04}").into_bytes();
      assert_eq!(eng.put(k, v).await.unwrap(), i);
    }
    let _ = eng.flush_wal().await.unwrap();
    // 62..=64 as single-record WAL segments.
    for i in 62_u64..=64 {
      let k = format!("k_{i:04}").into_bytes();
      let v = format!("v_{i:04}").into_bytes();
      assert_eq!(eng.put(k, v).await.unwrap(), i);
      let _ = eng.flush_wal().await.unwrap();
    }
    while eng.flush().await.unwrap().is_some() {}
    assert_eq!(eng.manifest_snapshot().wal_flushed_seq, 64);

    // Non-boundary truncation deletes 1..=9 with zero internal GETs.
    obj.reset_counters();
    let del_10 = eng.truncate_wal_before(10).await.unwrap();
    assert_eq!(del_10, 9);
    assert_eq!(eng.low_watermark_seq(), 10);
    let snap = obj.snapshot();
    assert_eq!(snap.get_calls, 0);
    assert!(snap.get_keys.is_empty());

    // Pause truncate(30) in flight on 15 while bounded concurrent peers (10..=14, 16..=29) finish.
    obj.stats.borrow_mut().pause_delete_key =
      Some(format!("shard/{shard_id}/wal/00000000000000000015"));
    let cancel_trunc1 = Rc::new(Notify::new());
    let trunc1 = spawn_local({
      let eng_t1 = eng.clone();
      let cancel = Rc::clone(&cancel_trunc1);
      async move { select(cancel.notified(), eng_t1.truncate_wal_before(30)).await }
    });
    obj.hooks.delete_entered.notified().await;

    // Seal 65..=68 while truncate(30) stays paused, keeping wal_flushed_seq at 64.
    let bg_val = vec![b'x'; 160];
    for i in 65_u64..=68 {
      let k = format!("bg_k_{i:04}").into_bytes();
      assert_eq!(eng.put(k, bg_val.clone()).await.unwrap(), i);
    }
    while eng.has_bg_wal_handle() {
      yield_now().await;
    }
    let _ = eng.flush_wal().await.unwrap();

    // Pause every WAL upload slot for 69..=72 before it touches the object store.
    obj.stats.borrow_mut().pause_wal_put = true;
    for i in 69_u64..=72 {
      let k = format!("bg_k_{i:04}").into_bytes();
      assert_eq!(eng.put(k, bg_val.clone()).await.unwrap(), i);
    }
    obj.hooks.wal_put_entered.notified().await;
    assert!(eng.has_bg_wal_handle());

    // Queue a second concurrent flush behind the paused background WAL upload.
    let cancel_flush = Rc::new(Notify::new());
    let flush_task = spawn_local({
      let eng_f = eng.clone();
      let cancel = Rc::clone(&cancel_flush);
      async move { select(cancel.notified(), eng_f.flush_wal()).await }
    });
    yield_now().await;
    yield_now().await;

    // Concurrent truncate to 60 deletes remaining 15 and 30..=57 (29 segments) without GETting internal segments.
    obj.reset_counters();
    let del_2 = eng.truncate_wal_before(60).await.unwrap();
    assert_eq!(eng.low_watermark_seq(), 60);
    assert_eq!(del_2, 29);
    let snap = obj.snapshot();
    assert_eq!(snap.get_calls, 1);
    assert_eq!(
      snap.get_keys,
      vec![format!("shard/{shard_id}/wal/00000000000000000058")]
    );
    for seq in [58_u64, 62, 63, 64, 65] {
      let key = ObjKey::parse(&format!("shard/{shard_id}/wal/{seq:020}")).unwrap();
      assert!(obj.inner.head(&key).await.is_ok());
    }

    // Cancel both in-flight tasks, close the engine, and release every pause hook.
    cancel_trunc1.notify_one();
    cancel_flush.notify_one();
    assert!(matches!(trunc1.await.unwrap(), Either::Left(())));
    assert!(matches!(flush_task.await.unwrap(), Either::Left(())));
    eng.mark_closed();
    assert!(eng.is_closed());
    yield_now().await;
    assert!(!eng.has_bg_wal_handle());
    obj.stats.borrow_mut().pause_wal_put = false;
    obj.hooks.delete_release.notify_waiter_li();
    obj.hooks.wal_put_release.notify_waiter_li();
    drop(eng);

    // Reopen at Epoch(2): replay restores 65..=68 but never sees cancelled 69..=72.
    let mut cfg2 = LsmCfg::new(shard_id, Epoch(2));
    cfg2.wal_group_max_bytes = 512;
    cfg2.wal_pending_max_bytes = 64 * 1024;
    let reopened = open_tracking(shard_id, 2, obj.clone(), cfg2).await;
    assert_eq!(reopened.low_watermark_seq(), 60);
    assert_eq!(reopened.manifest_snapshot().wal_flushed_seq, 64);
    for i in 1_u64..=64 {
      let k = format!("k_{i:04}").into_bytes();
      let v = format!("v_{i:04}").into_bytes();
      assert_eq!(reopened.get(&k).await.unwrap(), Some(v));
    }
    for i in 65_u64..=68 {
      let k = format!("bg_k_{i:04}").into_bytes();
      assert_eq!(reopened.get(&k).await.unwrap(), Some(bg_val.clone()));
    }
    for i in 69_u64..=72 {
      let k = format!("bg_k_{i:04}").into_bytes();
      assert_eq!(reopened.get(&k).await.unwrap(), None);
    }

    // Truncate to 65 deletes 58,62,63,64 with zero GETs and preserves live wal/65.
    obj.reset_counters();
    let del_65 = reopened.truncate_wal_before(65).await.unwrap();
    assert_eq!(del_65, 4);
    assert_eq!(reopened.low_watermark_seq(), 65);
    let snap = obj.snapshot();
    assert_eq!(snap.get_calls, 0);
    assert!(snap.get_keys.is_empty());
    let wal65 = ObjKey::parse(&format!("shard/{shard_id}/wal/00000000000000000065")).unwrap();
    assert!(obj.inner.head(&wal65).await.is_ok());

    reopened.close().await.unwrap();
    round_records.push((del_10, del_2, del_65));
  }
  assert_eq!(round_records.len(), 3);
  assert!(round_records.windows(2).all(|w| w[0] == w[1]));
}
