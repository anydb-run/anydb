//! Regression tests for `OS5_25`: streaming L0 SST flush via `SstStreamBuilder` +
//! `ObjStreamStore::put_stream`, bounded chunk buffers, zero-remnant cancellation,
//! epoch fencing, and `AlreadyExists` checksum/epoch idempotency verification.

use core::{
  cell::{Cell, RefCell},
  error::Error,
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_kv_format::{CodecKind, WalOp, shard_sst_key};
use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, LsmErr};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DEFAULT_CHUNK_BYTE, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
  UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::PlatDriver;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

struct SuspendForever;

impl Future for SuspendForever {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
    Poll::Pending
  }
}

#[derive(Default)]
struct StreamCtrl {
  unary_sst_puts: usize,
  stream_sst_puts: usize,
  chunks_seen: usize,
  max_chunk_byte: usize,
  total_stream_bytes: u64,
  cancel_on_chunk: Option<usize>,
  pause_on_chunk: Option<usize>,
  paused_entered: bool,
  paused_waker: Option<Waker>,
  inject_stale_epoch: Option<(Epoch, Epoch)>,
  transient_put_stream_errs: usize,
  already_exists_after_commit: bool,
  already_exists_conflict_key: Option<Box<str>>,
}

#[derive(Clone, Default)]
struct StreamInspectObj {
  inner: MemObjStore,
  ctrl: Rc<RefCell<StreamCtrl>>,
}

impl StreamInspectObj {
  fn reset_counters(&self) {
    let mut st = self.ctrl.borrow_mut();
    st.unary_sst_puts = 0;
    st.stream_sst_puts = 0;
    st.chunks_seen = 0;
    st.max_chunk_byte = 0;
    st.total_stream_bytes = 0;
  }
}

impl ObjStore for StreamInspectObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().contains("/sst/") {
      self.ctrl.borrow_mut().unary_sst_puts += 1;
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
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

impl ObjStreamStore for StreamInspectObj {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, mut next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let is_sst = init.key.as_str().contains("/sst/");
    if is_sst {
      let mut st = self.ctrl.borrow_mut();
      st.stream_sst_puts += 1;
      if let Some((expected, actual)) = st.inject_stale_epoch.take() {
        return Err(ObjErr::StaleEpoch { expected, actual });
      }
      if st.transient_put_stream_errs > 0 {
        st.transient_put_stream_errs -= 1;
        return Err(ObjErr::PeerDraining);
      }
      if st.already_exists_conflict_key.as_deref() == Some(init.key.as_str()) {
        st.already_exists_conflict_key = None;
        return Err(ObjErr::AlreadyExists);
      }
    }

    let ctrl_ref = Rc::clone(&self.ctrl);
    let local_chunk_idx = Cell::new(0_usize);
    let res = self
      .inner
      .put_stream(init, || {
        let idx = local_chunk_idx.get().saturating_add(1);
        local_chunk_idx.set(idx);
        let chunk_fut = next_chunk();
        let ctrl = Rc::clone(&ctrl_ref);
        async move {
          let next = chunk_fut.await?;
          let Some(chunk) = next else {
            return Ok(None);
          };
          if is_sst {
            let (do_cancel, do_pause) = {
              let mut st = ctrl.borrow_mut();
              st.chunks_seen = st.chunks_seen.saturating_add(1);
              st.max_chunk_byte = st.max_chunk_byte.max(chunk.len());
              st.total_stream_bytes = st.total_stream_bytes.saturating_add(chunk.len() as u64);
              let cancel = st.cancel_on_chunk == Some(idx);
              let pause = st.pause_on_chunk == Some(idx);
              if pause {
                st.paused_entered = true;
                if let Some(w) = st.paused_waker.take() {
                  w.wake();
                }
              }
              (cancel, pause)
            };
            if do_cancel {
              return Err(ObjErr::Cancelled);
            }
            if do_pause {
              SuspendForever.await;
            }
          }
          Ok(Some(chunk))
        }
      })
      .await?;

    if is_sst && self.ctrl.borrow().already_exists_after_commit {
      self.ctrl.borrow_mut().already_exists_after_commit = false;
      return Err(ObjErr::AlreadyExists);
    }
    Ok(res)
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

fn new_cache() -> MockHybridCache {
  MockHybridCache::new(MockCacheCfg {
    mem_cap_byte: 4 * 1024 * 1024,
    ..MockCacheCfg::default()
  })
}

fn make_val(seed: usize, len: usize) -> Vec<u8> {
  let fill = ((seed % 251) as u8).max(1);
  let mut val = vec![fill; len];
  let tag = format!("entry-{seed:05}:");
  let copy_len = tag.len().min(val.len());
  val[..copy_len].copy_from_slice(&tag.as_bytes()[..copy_len]);
  val
}

#[hio::test]
async fn os5_25_flush_64mib_sst_streams_multi_chunk_without_unary_put() -> TestResult {
  let obj = StreamInspectObj::default();
  let mut cfg = LsmCfg::new(10, Epoch(1));
  cfg.l0_compression = Some(CodecKind::Raw);
  cfg.memtable_max_byte = 128 * 1024 * 1024;
  cfg.wal_group_max_bytes = 4 * 1024 * 1024;
  cfg.durability = DurabilityMode::AsyncBatch;
  let eng: LsmEngine<StreamInspectObj, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg.clone(), obj.clone(), new_cache()).await?;

  // Write 1,024 x 64 KiB (~64 MiB) across 32 batches, then flush one L0 SST via stream.
  let val_len = 64 * 1024;
  for batch_idx in 0..32_usize {
    let mut ops = Vec::with_capacity(32);
    for inner_idx in 0..32_usize {
      let idx = batch_idx * 32 + inner_idx;
      let key = format!("k-{idx:05}").into_bytes();
      let val = make_val(idx, val_len);
      ops.push(WalOp::put(key, val));
    }
    eng.write_batch(ops, None).await?;
  }

  obj.reset_counters();
  eng.flush().await?;

  {
    let st = obj.ctrl.borrow();
    assert_eq!(st.unary_sst_puts, 0, "SST flush must never call unary put");
    assert_eq!(st.stream_sst_puts, 1, "expected exactly 1 SST put_stream");
    assert!(
      st.max_chunk_byte <= DEFAULT_CHUNK_BYTE,
      "chunk size {} exceeded DEFAULT_CHUNK_BYTE {}",
      st.max_chunk_byte,
      DEFAULT_CHUNK_BYTE
    );
    assert!(
      st.chunks_seen >= 200,
      "64 MiB SST should stream across >= 200 bounded chunks, saw {}",
      st.chunks_seen
    );
    assert!(
      st.total_stream_bytes >= 64 * 1024 * 1024,
      "streamed bytes {} below 64 MiB",
      st.total_stream_bytes
    );
  }

  for probe in [0_usize, 511, 1023] {
    let key = format!("k-{probe:05}").into_bytes();
    let got = eng.get(&key).await?;
    assert_eq!(got, Some(make_val(probe, val_len)));
  }
  eng.close().await?;

  cfg.epoch = Epoch(2);
  let reopened: LsmEngine<StreamInspectObj, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg, obj, new_cache()).await?;
  for probe in [1_usize, 777] {
    let key = format!("k-{probe:05}").into_bytes();
    let got = reopened.get(&key).await?;
    assert_eq!(got, Some(make_val(probe, val_len)));
  }
  reopened.close().await?;
  Ok(())
}

#[hio::test]
async fn os5_25_mid_stream_cancel_and_future_drop_leave_no_sst_remnant() -> TestResult {
  // Subcase A: backend returns ObjErr::Cancelled on chunk 3 of a multi-chunk flush.
  let obj_cancel = StreamInspectObj::default();
  obj_cancel.ctrl.borrow_mut().cancel_on_chunk = Some(3);
  let mut cfg_a = LsmCfg::new(11, Epoch(1));
  cfg_a.l0_compression = Some(CodecKind::Raw);
  cfg_a.durability = DurabilityMode::AsyncBatch;
  let eng_a: LsmEngine<StreamInspectObj, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg_a, obj_cancel.clone(), new_cache()).await?;
  for i in 0..24_usize {
    eng_a
      .put(format!("c-{i:04}").into_bytes(), make_val(i, 64 * 1024))
      .await?;
  }
  let cancel_res = eng_a.flush().await;
  assert!(cancel_res.is_err(), "cancelled stream flush must fail");
  let sst_page_a = obj_cancel
    .list_page(&ListPageReq::prefix("shard/11/sst/", 64))
    .await?;
  assert!(
    sst_page_a.item_li.is_empty(),
    "cancelled stream must leave 0 SST objects, found {:?}",
    sst_page_a.item_li
  );

  // Subcase B: dropping the flush future mid-stream leaves 0 SST objects.
  let obj_drop = StreamInspectObj::default();
  obj_drop.ctrl.borrow_mut().pause_on_chunk = Some(2);
  let mut cfg_b = LsmCfg::new(12, Epoch(1));
  cfg_b.l0_compression = Some(CodecKind::Raw);
  cfg_b.durability = DurabilityMode::AsyncBatch;
  let eng_b: LsmEngine<StreamInspectObj, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg_b, obj_drop.clone(), new_cache()).await?;
  for i in 0..24_usize {
    eng_b
      .put(format!("d-{i:04}").into_bytes(), make_val(i, 64 * 1024))
      .await?;
  }
  {
    let mut flush_fut = pin!(eng_b.flush());
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    for _ in 0..64 {
      let poll = flush_fut.as_mut().poll(&mut cx);
      assert!(
        poll.is_pending(),
        "expected stream flush to suspend on chunk 2"
      );
      if obj_drop.ctrl.borrow().paused_entered {
        break;
      }
    }
    assert!(
      obj_drop.ctrl.borrow().paused_entered,
      "stream flush did not reach paused chunk 2"
    );
  }
  let sst_page_b = obj_drop
    .list_page(&ListPageReq::prefix("shard/12/sst/", 64))
    .await?;
  assert!(
    sst_page_b.item_li.is_empty(),
    "dropped stream future must abort staging with 0 SST objects left"
  );
  Ok(())
}

#[hio::test]
async fn os5_25_stream_put_stale_epoch_and_already_exists_idempotency() -> TestResult {
  // 1. StaleEpoch during put_stream propagates LsmErr::Fenced cleanly.
  let obj_fence = StreamInspectObj::default();
  obj_fence.ctrl.borrow_mut().inject_stale_epoch = Some((Epoch(9), Epoch(1)));
  let mut cfg1 = LsmCfg::new(13, Epoch(1));
  cfg1.durability = DurabilityMode::AsyncBatch;
  let eng1: LsmEngine<StreamInspectObj, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg1, obj_fence, new_cache()).await?;
  eng1.put(b"k1".to_vec(), b"v1".to_vec()).await?;
  let fenced = eng1.flush().await;
  assert!(
    matches!(
      fenced,
      Err(LsmErr::Fenced {
        expected: Epoch(9),
        actual: Epoch(1)
      })
    ),
    "expected Fenced on StaleEpoch, got {fenced:?}"
  );

  // 2. Conflicting object on AlreadyExists fails head checksum verification -> ManifestConflict.
  let obj_conflict = StreamInspectObj::default();
  let conflict_key = ObjKey::parse(&shard_sst_key(14, 1))?;
  obj_conflict
    .inner
    .put(
      &conflict_key,
      b"stale-corrupt-payload",
      PutCond::fence("shard:14", Epoch(1)),
    )
    .await?;
  obj_conflict.ctrl.borrow_mut().already_exists_conflict_key = Some(conflict_key.as_str().into());
  let mut cfg2 = LsmCfg::new(14, Epoch(1));
  cfg2.durability = DurabilityMode::AsyncBatch;
  let eng2: LsmEngine<StreamInspectObj, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg2, obj_conflict, new_cache()).await?;
  eng2.put(b"k2".to_vec(), b"v2".to_vec()).await?;
  let conflict_err = eng2.flush().await;
  assert!(
    matches!(conflict_err, Err(LsmErr::ManifestConflict { version: 1 })),
    "expected ManifestConflict on mismatched AlreadyExists, got {conflict_err:?}"
  );

  // 3. Ambiguous AlreadyExists after remote commit succeeds via head (epoch, size, checksum) check.
  let obj_idem = StreamInspectObj::default();
  obj_idem.ctrl.borrow_mut().already_exists_after_commit = true;
  let mut cfg3 = LsmCfg::new(15, Epoch(1));
  cfg3.l0_compression = Some(CodecKind::Raw);
  cfg3.durability = DurabilityMode::AsyncBatch;
  let eng3: LsmEngine<StreamInspectObj, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg3, obj_idem, new_cache()).await?;
  for i in 0..16_usize {
    eng3
      .put(format!("m-{i:04}").into_bytes(), make_val(i, 64 * 1024))
      .await?;
  }
  eng3.flush().await?;
  assert_eq!(
    eng3.get(b"m-0008").await?,
    Some(make_val(8, 64 * 1024)),
    "idempotent AlreadyExists verification must commit manifest and serve data"
  );
  eng3.close().await?;

  // 4. Transient PeerDraining errors during put_stream retry with ExpBackoff and succeed.
  let obj_retry = StreamInspectObj::default();
  obj_retry.ctrl.borrow_mut().transient_put_stream_errs = 2;
  let mut cfg4 = LsmCfg::new(16, Epoch(1));
  cfg4.l0_compression = Some(CodecKind::Raw);
  cfg4.durability = DurabilityMode::AsyncBatch;
  let eng4: LsmEngine<StreamInspectObj, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg4, obj_retry.clone(), new_cache()).await?;
  eng4.put(b"retry-k".to_vec(), b"retry-v".to_vec()).await?;
  eng4.flush().await?;
  assert_eq!(
    obj_retry.ctrl.borrow().stream_sst_puts,
    3,
    "expected 2 transient put_stream failures followed by 1 successful upload"
  );
  assert_eq!(eng4.get(b"retry-k").await?, Some(b"retry-v".to_vec()));
  eng4.close().await?;
  Ok(())
}
