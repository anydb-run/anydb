//! Regression tests for `GV2_13`: foreground S3 `PUT`/`DELETE` paths accumulate stat
//! deltas without calling `flush_stat_deltas`, while background sweeps and shutdown
//! drain paths flush deltas consistently.

mod common;
#[path = "os2_02_pack_e2e/pack_store.rs"]
mod pack_store;

use core::{
  cell::{Cell, RefCell},
  error::Error,
  future::Future,
  time::Duration,
};
use std::{net::SocketAddr, rc::Rc};

use anydb_mock_kv::MemKvStore;
use anydb_net::Shutdown;
use anydb_s3_gateway::{S3GatewayCfg, bind_s3_gateway};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStorageStats,
  ObjStore, ObjStreamStore, PackSealResult, PackWriteItem, PackedNeedleRef, PutCond, RangeSpec,
  StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{EngineMask, Epoch};
use anydb_tenant::TenantPlane;
use common::{HttpResp, send_signed, setup_tenant_owner};
use hio::{Runtime, spawn_local, time::sleep};
use pack_store::PackMemObjStore;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn apply_signed(base: u64, delta: i64) -> u64 {
  if delta >= 0 {
    base.saturating_add(delta as u64)
  } else {
    base.saturating_sub(delta.unsigned_abs())
  }
}

#[derive(Clone, Default)]
struct TrackingPackStore {
  inner: PackMemObjStore,
  buffered: Rc<RefCell<ObjStorageStats>>,
  persisted: Rc<RefCell<ObjStorageStats>>,
  flush_cnt: Rc<Cell<usize>>,
  pack_needles: Rc<RefCell<Vec<(String, u64, u64)>>>,
}

impl TrackingPackStore {
  fn buffered_stats(&self) -> ObjStorageStats {
    *self.buffered.borrow()
  }

  fn persisted_stats(&self) -> ObjStorageStats {
    *self.persisted.borrow()
  }

  fn flush_count(&self) -> usize {
    self.flush_cnt.get()
  }

  fn reset_flush_count(&self) {
    self.flush_cnt.set(0);
  }
}

impl ObjStore for TrackingPackStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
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
    let removed = self.inner.delete(key, cond).await?;
    if removed {
      let mut packs = self.pack_needles.borrow_mut();
      if let Some(pos) = packs.iter().position(|(k, ..)| k == key.as_str()) {
        let (_, total, live) = packs.swap_remove(pos);
        let mut st = self.buffered.borrow_mut();
        st.pack_total_bytes = st.pack_total_bytes.saturating_sub(total);
        st.pack_live_bytes = st.pack_live_bytes.saturating_sub(live);
      }
    }
    Ok(removed)
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }

  async fn put_packed_batch(
    &self,
    key: &ObjKey,
    pack_id: u64,
    items: &[PackWriteItem<'_>],
    cond: PutCond,
  ) -> ObjResult<PackSealResult> {
    let seal = self
      .inner
      .put_packed_batch(key, pack_id, items, cond)
      .await?;
    let mut st = self.buffered.borrow_mut();
    st.pack_total_bytes = st.pack_total_bytes.saturating_add(seal.meta.size_byte);
    st.pack_live_bytes = st.pack_live_bytes.saturating_add(seal.live_bytes);
    self.pack_needles.borrow_mut().push((
      key.as_str().to_owned(),
      seal.meta.size_byte,
      seal.live_bytes,
    ));
    Ok(seal)
  }

  async fn get_packed_needle_at(
    &self,
    key: &ObjKey,
    needle: PackedNeedleRef,
  ) -> ObjResult<Vec<u8>> {
    self.inner.get_packed_needle_at(key, needle).await
  }

  async fn range_read_packed_needle_at(
    &self,
    key: &ObjKey,
    needle: PackedNeedleRef,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    self
      .inner
      .range_read_packed_needle_at(key, needle, range)
      .await
  }

  async fn compact_packed_volume(
    &self,
    old_key: &ObjKey,
    new_key: &ObjKey,
    new_pack_id: u64,
    live_blob_ids: &[u64],
    cond: PutCond,
  ) -> ObjResult<Option<PackSealResult>> {
    self
      .inner
      .compact_packed_volume(old_key, new_key, new_pack_id, live_blob_ids, cond)
      .await
  }

  fn record_pack_stat_delta(&self, total_delta: i64, live_delta: i64) {
    let mut st = self.buffered.borrow_mut();
    st.pack_total_bytes = apply_signed(st.pack_total_bytes, total_delta);
    st.pack_live_bytes = apply_signed(st.pack_live_bytes, live_delta);
  }

  fn record_blob_ref_delta(&self, logical_delta: i64, unique_delta: i64) {
    let mut st = self.buffered.borrow_mut();
    st.dedup_logical_bytes = apply_signed(st.dedup_logical_bytes, logical_delta);
    st.dedup_unique_bytes = apply_signed(st.dedup_unique_bytes, unique_delta);
  }

  async fn flush_stat_deltas(&self) {
    self.flush_cnt.set(self.flush_cnt.get().saturating_add(1));
    *self.persisted.borrow_mut() = *self.buffered.borrow();
  }

  async fn delete_empty_pack(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    let removed = self.inner.delete(key, cond).await?;
    if removed {
      let mut packs = self.pack_needles.borrow_mut();
      if let Some(pos) = packs.iter().position(|(k, ..)| k == key.as_str()) {
        let (_, total, _) = packs.swap_remove(pos);
        let mut st = self.buffered.borrow_mut();
        st.pack_total_bytes = st.pack_total_bytes.saturating_sub(total);
      }
    }
    Ok(removed)
  }

  fn storage_stats(&self) -> ObjStorageStats {
    *self.buffered.borrow()
  }
}

impl ObjStreamStore for TrackingPackStore {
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

async fn req(
  addr: SocketAddr,
  method: &str,
  path: &str,
  creds: (&str, &[u8]),
  body: &[u8],
) -> HttpResp {
  let host = addr.to_string();
  send_signed((addr, &host), method, path, creds, &[], body).await
}

#[test]
fn foreground_100_put_delete_emits_zero_flushes_and_shutdown_persists() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let obj = TrackingPackStore::default();
    let plane = TenantPlane::new(kv.clone())?;
    plane.bootstrap_root(EngineMask::ALL).await?;
    let (_, _, ak, sk) = setup_tenant_owner(&plane, "gv213t", "gv213t", b"gv213-secret").await;
    drop(plane);

    let cfg = S3GatewayCfg {
      max_skew_secs: None,
      cleanup_sweep_interval: None,
      ..S3GatewayCfg::default()
    };
    let stop = Shutdown::new();
    let bound = bind_s3_gateway(
      "127.0.0.1:0".parse()?,
      kv.clone(),
      obj.clone(),
      cfg,
      stop.clone(),
    )?;
    bound.store().set_pack_batch_cfg(64 * 1024, 1);
    let addr = bound.local_addr()?;
    let srv = spawn_local(async move { bound.serve().await });
    let creds = (ak.as_str(), sk.as_slice());

    assert_eq!(req(addr, "PUT", "/gv213b", creds, b"").await.status, 200);

    // 100 packed PUTs must accumulate buffered deltas with zero foreground flush calls.
    for idx in 0..100_usize {
      let mut body = vec![0x41_u8; 20_000];
      body[..8].copy_from_slice(&(idx as u64).to_be_bytes());
      let path = format!("/gv213b/obj-{idx:03}.bin");
      assert_eq!(req(addr, "PUT", &path, creds, &body).await.status, 200);
      assert_eq!(
        obj.flush_count(),
        0,
        "foreground PUT {idx} must not flush stat deltas synchronously"
      );
    }
    let after_puts = obj.buffered_stats();
    assert_eq!(after_puts.pack_live_bytes, 100 * 20_000);
    assert_eq!(after_puts.dedup_logical_bytes, 100 * 20_000);
    assert_eq!(after_puts.dedup_unique_bytes, 100 * 20_000);
    assert_eq!(obj.persisted_stats(), ObjStorageStats::default());

    // 100 DELETEs also emit zero foreground flushes.
    for idx in 0..100_usize {
      let path = format!("/gv213b/obj-{idx:03}.bin");
      assert_eq!(req(addr, "DELETE", &path, creds, b"").await.status, 204);
      assert_eq!(
        obj.flush_count(),
        0,
        "foreground DELETE {idx} must not flush stat deltas synchronously"
      );
    }
    assert_eq!(obj.buffered_stats().dedup_logical_bytes, 0);
    assert_eq!(obj.buffered_stats().dedup_unique_bytes, 0);

    // Graceful shutdown flushes buffered deltas to persisted state.
    stop.trigger();
    srv.await??;
    assert!(obj.flush_count() >= 1);
    assert_eq!(obj.persisted_stats(), obj.buffered_stats());
    Ok(())
  }))
}

#[test]
fn background_sweep_flushes_stat_deltas_periodically() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let obj = TrackingPackStore::default();
    let plane = TenantPlane::new(kv.clone())?;
    plane.bootstrap_root(EngineMask::ALL).await?;
    let (_, _, ak, sk) = setup_tenant_owner(&plane, "gv213bg", "gv213bg", b"gv213-bg-sec").await;
    drop(plane);

    let cfg = S3GatewayCfg {
      max_skew_secs: None,
      cleanup_sweep_interval: Some(Duration::from_millis(20)),
      ..S3GatewayCfg::default()
    };
    let stop = Shutdown::new();
    let bound = bind_s3_gateway(
      "127.0.0.1:0".parse()?,
      kv.clone(),
      obj.clone(),
      cfg,
      stop.clone(),
    )?;
    bound.store().set_pack_batch_cfg(64 * 1024, 1);
    let addr = bound.local_addr()?;
    let srv = spawn_local(async move { bound.serve().await });
    let creds = (ak.as_str(), sk.as_slice());

    assert_eq!(req(addr, "PUT", "/bgb", creds, b"").await.status, 200);
    obj.reset_flush_count();

    for idx in 0..10_usize {
      let mut body = vec![0x5A_u8; 20_000];
      body[..8].copy_from_slice(&(idx as u64).to_be_bytes());
      let path = format!("/bgb/item-{idx:02}.bin");
      assert_eq!(req(addr, "PUT", &path, creds, &body).await.status, 200);
    }

    // Background sweep tick persists stats without requiring server shutdown.
    let mut flushed = false;
    for _ in 0..50 {
      if obj.flush_count() > 0 && obj.persisted_stats() == obj.buffered_stats() {
        flushed = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(
      flushed,
      "background sweep should flush buffered deltas periodically"
    );
    assert_eq!(obj.persisted_stats().dedup_unique_bytes, 10 * 20_000);

    stop.trigger();
    srv.await??;
    Ok(())
  }))
}
