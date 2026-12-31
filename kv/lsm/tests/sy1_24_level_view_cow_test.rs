//! Regression tests for SY1_24 LevelView per-level COW, single SstMeta ownership, and O(N + M) edit deletion.

use core::{
  cell::RefCell,
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{error::Error, rc::Rc};

use anydb_kv_format::{EntryKind, FilterKeyDomain, Manifest, SstBuilder, SstMeta, encode_manifest};
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, spawn_local};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[derive(Default)]
struct PauseState {
  arm_range_pause: bool,
  range_paused: bool,
  entered_waker: Option<Waker>,
  release_waker: Option<Waker>,
}

#[derive(Clone, Default)]
struct PausingObjStore {
  inner: MemObjStore,
  st: Rc<RefCell<PauseState>>,
}

impl PausingObjStore {
  fn arm_range_pause(&self) {
    let mut s = self.st.borrow_mut();
    s.arm_range_pause = true;
    s.range_paused = false;
    s.entered_waker = None;
    s.release_waker = None;
  }

  async fn wait_range_paused(&self) {
    struct WaitEntered(Rc<RefCell<PauseState>>);
    impl Future for WaitEntered {
      type Output = ();
      fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut s = self.0.borrow_mut();
        if s.range_paused {
          Poll::Ready(())
        } else {
          s.entered_waker = Some(cx.waker().clone());
          Poll::Pending
        }
      }
    }
    WaitEntered(Rc::clone(&self.st)).await;
  }

  fn release_range_pause(&self) {
    let wk = {
      let mut s = self.st.borrow_mut();
      s.range_paused = false;
      s.release_waker.take()
    };
    if let Some(w) = wk {
      w.wake();
    }
  }
}

impl ObjStreamStore for PausingObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

impl ObjStore for PausingObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    if key.as_str().contains("/sst/") {
      let should_pause = {
        let mut s = self.st.borrow_mut();
        if s.arm_range_pause {
          s.arm_range_pause = false;
          s.range_paused = true;
          true
        } else {
          false
        }
      };
      if should_pause {
        if let Some(w) = self.st.borrow_mut().entered_waker.take() {
          w.wake();
        }
        struct WaitRel(Rc<RefCell<PauseState>>);
        impl Future for WaitRel {
          type Output = ();
          fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
            let mut s = self.0.borrow_mut();
            if !s.range_paused {
              Poll::Ready(())
            } else {
              s.release_waker = Some(cx.waker().clone());
              Poll::Pending
            }
          }
        }
        WaitRel(Rc::clone(&self.st)).await;
      }
    }
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[hio::test]
async fn sy1_24_concurrent_scan_flush_zero_l1_clone_and_single_sst_meta_buffer() -> TestResult {
  let obj = PausingObjStore::default();
  let shard_id = 124_u64;
  let mut sst_li = Vec::with_capacity(1_000);

  // Build real SST bytes for `k_0500` (sst_id = 501) so a paused concurrent scan reads it.
  let mut b = SstBuilder::new(4096).with_level(1)?;
  b.push(b"k_0500", EntryKind::Put, b"v_0500_l1")?;
  let target_built = b.finish()?;
  let target_key = ObjKey::parse(&format!("shard/{shard_id}/sst/{:020}", 501_u64))?;
  obj
    .put(
      &target_key,
      &target_built.bytes,
      PutCond::fence("shard:124", Epoch(1)),
    )
    .await?;

  for i in 0_u64..1_000 {
    let id = i + 1;
    if id == 501 {
      sst_li.push(SstMeta::new(
        id,
        1,
        target_built.min_key.clone(),
        target_built.max_key.clone(),
        target_built.bytes.len() as u64,
        target_built.entry_cnt,
        FilterKeyDomain::FullKey,
      ));
    } else {
      let k = format!("k_{i:04}").into_bytes();
      sst_li.push(SstMeta::new(
        id,
        1,
        k.clone(),
        k,
        4096,
        16,
        FilterKeyDomain::FullKey,
      ));
    }
  }
  let seed_manifest = Manifest {
    shard_id,
    epoch: 1,
    edit_seq: 0,
    next_sst_id: 1_001,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    sst_li,
    checkpoints: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  let encoded = encode_manifest(&seed_manifest)?;
  let m_key = ObjKey::parse(&format!("shard/{shard_id}/manifest"))?;
  obj
    .put(&m_key, &encoded, PutCond::fence("shard:124", Epoch(1)))
    .await?;

  let mut cfg = LsmCfg::new(shard_id, Epoch(1));
  cfg.durability = DurabilityMode::AsyncBatch;
  cfg.manifest_checkpoint_interval = 16;
  let eng = LsmEngine::<_, PlatDriver, _>::open_with_cache(
    cfg,
    obj.clone(),
    MockHybridCache::new(MockCacheCfg::default()),
  )
  .await?;

  let stats_before = eng.level_view_stats();
  assert_eq!(stats_before.total_sst_cnt, 1_000);
  assert_eq!(stats_before.level_vec_ptrs.len(), 1);
  assert_eq!(stats_before.level_vec_ptrs[0].0, 1);
  let (meta_ptr_before, min_key_ptr_before, strong_before) = stats_before
    .first_l1_meta_info
    .ok_or("missing first L1 SstMeta info")?;
  assert_eq!(strong_before, 1);

  // Hold a live `level_view` reference inside an in-flight paused scan across `flush()`.
  obj.arm_range_pause();
  let eng_scan = eng.clone();
  let scan_task = spawn_local(async move { eng_scan.scan(b"k_0500", b"k_0501", false, 4).await });
  obj.wait_range_paused().await;

  // Flush 1 new L0 SST while `scan_task` holds the prior `level_view` snapshot.
  eng
    .put(b"k_0500".to_vec(), b"v_0500_l0_new".to_vec())
    .await?;
  let flushed = eng.flush().await?.ok_or("expected flushed L0 SST")?;
  assert_eq!(flushed.level, 0);
  assert_eq!(flushed.sst_id, 1_001);

  let stats_after = eng.level_view_stats();
  assert_eq!(stats_after.total_sst_cnt, 1_001);
  // L0 slice was COW-updated because `scan_task` held `level_view`, while L1 stayed untouched.
  assert_ne!(stats_after.l0_vec_ptr, stats_before.l0_vec_ptr);
  assert_eq!(stats_after.level_vec_ptrs, stats_before.level_vec_ptrs);
  let (meta_ptr_after, min_key_ptr_after, strong_after) = stats_after
    .first_l1_meta_info
    .ok_or("missing post-flush first L1 SstMeta info")?;
  assert_eq!(meta_ptr_after, meta_ptr_before);
  assert_eq!(min_key_ptr_after, min_key_ptr_before);
  assert_eq!(strong_after, 1);

  // Release the paused scan: it finishes reading its pre-flush L1 snapshot, while new reads see L0.
  obj.release_range_pause();
  let scan_rows = scan_task.await??;
  assert_eq!(scan_rows, vec![(b"k_0500".to_vec(), b"v_0500_l1".to_vec())]);
  assert_eq!(eng.get(b"k_0500").await?, Some(b"v_0500_l0_new".to_vec()));

  let stats_settled = eng.level_view_stats();
  let (_, _, strong_settled) = stats_settled
    .first_l1_meta_info
    .ok_or("missing settled L1 SstMeta info")?;
  assert_eq!(strong_settled, 1);
  Ok(())
}

#[hio::test]
async fn sy1_24_compaction_2048_sst_linear_delete_and_local_binary_insert() -> TestResult {
  let obj = PausingObjStore::default();
  let shard_id = 125_u64;
  let mut sst_li = Vec::with_capacity(4_096);

  // Seed 2048 L0 SSTs (IDs 1..=2048) and 2048 non-overlapping L1 SSTs (IDs 2049..=4096).
  for i in 0_u64..2_048 {
    let id = i + 1;
    let k = format!("l0_{i:04}").into_bytes();
    sst_li.push(SstMeta::new(
      id,
      0,
      k.clone(),
      k,
      1024,
      4,
      FilterKeyDomain::FullKey,
    ));
  }
  for i in 0_u64..2_048 {
    let id = 2_049 + i;
    let k = format!("m_{i:04}").into_bytes();
    sst_li.push(SstMeta::new(
      id,
      1,
      k.clone(),
      k,
      4096,
      16,
      FilterKeyDomain::FullKey,
    ));
  }

  let seed_manifest = Manifest {
    shard_id,
    epoch: 1,
    edit_seq: 0,
    next_sst_id: 4_097,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    sst_li,
    checkpoints: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  let encoded = encode_manifest(&seed_manifest)?;
  let m_key = ObjKey::parse(&format!("shard/{shard_id}/manifest"))?;
  obj
    .put(&m_key, &encoded, PutCond::fence("shard:125", Epoch(1)))
    .await?;

  let mut cfg = LsmCfg::new(shard_id, Epoch(1));
  cfg.manifest_checkpoint_interval = 2;
  let eng = LsmEngine::<_, PlatDriver, _>::open_with_cache(
    cfg,
    obj.clone(),
    MockHybridCache::new(MockCacheCfg::default()),
  )
  .await?;

  let stats_before = eng.level_view_stats();
  assert_eq!(stats_before.total_sst_cnt, 4_096);

  // Compact all 2048 L0 SSTs into 1 disjoint L1 SST inserted in the middle of L1 (`m_1023_5`).
  let mut b = SstBuilder::new(4096).with_level(1)?;
  b.push(b"m_1023_5", EntryKind::Put, b"compacted_mid")?;
  let built = b.finish()?;
  let out_id = 4_097_u64;
  let out_key = ObjKey::parse(&format!("shard/{shard_id}/sst/{out_id:020}"))?;
  obj
    .put(
      &out_key,
      &built.bytes,
      PutCond::fence("shard:125", Epoch(1)),
    )
    .await?;
  let out_meta = SstMeta::new(
    out_id,
    1,
    built.min_key,
    built.max_key,
    built.bytes.len() as u64,
    built.entry_cnt,
    FilterKeyDomain::FullKey,
  );

  let del_ids: Vec<u64> = (1..=2_048_u64).collect();
  eng.publish_compaction(&del_ids, vec![out_meta]).await?;

  let stats_after = eng.level_view_stats();
  assert_eq!(stats_after.total_sst_cnt, 2_049);
  let delta_cmp = stats_after
    .edit_cmp_cnt
    .saturating_sub(stats_before.edit_cmp_cnt);
  // Linear O(N + M) deletion + O(log N) binary insertion uses ~4.1k comparisons, never >4M.
  assert!(
    delta_cmp < 20_000,
    "expected linear edit comparisons < 20000, got {delta_cmp}"
  );
  assert_eq!(eng.get(b"m_1023_5").await?, Some(b"compacted_mid".to_vec()));

  // Verify <= 8 deletion path + overlapping L1 insertion + checkpoint manifest export/reopen.
  let mut overlap_b = SstBuilder::new(4096).with_level(1)?;
  overlap_b.push(b"m_1023", EntryKind::Put, b"ov_lo")?;
  overlap_b.push(b"m_1024", EntryKind::Put, b"ov_hi")?;
  let overlap_built = overlap_b.finish()?;
  let ov_id = 4_098_u64;
  let ov_key = ObjKey::parse(&format!("shard/{shard_id}/sst/{ov_id:020}"))?;
  obj
    .put(
      &ov_key,
      &overlap_built.bytes,
      PutCond::fence("shard:125", Epoch(1)),
    )
    .await?;
  let ov_meta = SstMeta::new(
    ov_id,
    1,
    overlap_built.min_key,
    overlap_built.max_key,
    overlap_built.bytes.len() as u64,
    overlap_built.entry_cnt,
    FilterKeyDomain::FullKey,
  );
  eng
    .publish_compaction(&[out_id, 2_049, 2_050], vec![ov_meta])
    .await?;

  let snap = eng.manifest_snapshot();
  assert_eq!(snap.sst_li.len(), 2_047);
  assert_eq!(snap.edit_seq, 2);
  assert_eq!(eng.get(b"m_1023").await?, Some(b"ov_lo".to_vec()));
  assert_eq!(eng.get(b"m_1024").await?, Some(b"ov_hi".to_vec()));

  // Reopen at epoch 2 to verify checkpointed Manifest exported from LevelView reloads cleanly.
  let reopened = LsmEngine::<_, PlatDriver, _>::open_with_cache(
    LsmCfg::new(shard_id, Epoch(2)),
    obj,
    MockHybridCache::new(MockCacheCfg::default()),
  )
  .await?;
  assert_eq!(reopened.manifest_snapshot().sst_li.len(), 2_047);
  assert_eq!(reopened.get(b"m_1023").await?, Some(b"ov_lo".to_vec()));
  assert_eq!(reopened.get(b"m_1024").await?, Some(b"ov_hi".to_vec()));
  Ok(())
}
