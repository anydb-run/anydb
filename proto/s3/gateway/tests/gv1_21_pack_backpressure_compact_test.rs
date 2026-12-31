//! `GV1_21` tests: PackBatchState queue/byte backpressure, O(1) waiter cancellation,
//! read-lease protection across pack compaction, delete error propagation, and background compaction.

mod common;
#[path = "common/pack_intent.rs"]
mod pack_intent;

use core::{
  cell::{Cell, RefCell},
  error::Error,
  future::{Future, poll_fn},
  mem::take,
  task::{Poll, Waker},
  time::Duration,
};
use std::rc::Rc;

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::{
  PackCatalogRecord,
  key::{pack_catalog_key, pack_catalog_range},
};
use anydb_s3_gateway::{PackSubmitResult, S3ErrCode, S3GatewayCfg, S3Store, bind_s3_gateway};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PackSealResult, PackWriteItem, PackedNeedleRef, PutCond, RangeSpec, StreamGetReq,
  StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{EngineMask, Epoch};
use anydb_tenant::TenantPlane;
use common::{send_signed, setup_tenant_owner};
use crc32c_simd::crc32c;
use hio::{
  spawn_local,
  time::{sleep, timeout},
  yield_now,
};
use pack_intent::expire_retired_pack_intents;

const VOLUME_MAGIC: &[u8; 8] = b"PKVOL001";
const VOLUME_HDR_LEN: usize = 16;
const NEEDLE_HDR_LEN: usize = 16;

#[derive(Clone, Default)]
struct AsyncGate(Rc<RefCell<GateState>>);

#[derive(Default)]
struct GateState {
  open: bool,
  wakers: Vec<Waker>,
}

impl AsyncGate {
  fn open(&self) {
    let wakers = {
      let mut st = self.0.borrow_mut();
      st.open = true;
      take(&mut st.wakers)
    };
    for w in wakers {
      w.wake();
    }
  }

  async fn wait(&self) {
    poll_fn(|cx| {
      let mut st = self.0.borrow_mut();
      if st.open {
        return Poll::Ready(());
      }
      st.wakers.push(cx.waker().clone());
      Poll::Pending
    })
    .await;
  }
}

fn build_volume(pack_id: u64, items: &[(u64, &[u8])]) -> (Vec<u8>, u64, Vec<PackedNeedleRef>) {
  let mut buf = Vec::new();
  buf.extend_from_slice(VOLUME_MAGIC);
  buf.extend_from_slice(&pack_id.to_be_bytes());
  let mut needles = Vec::with_capacity(items.len());
  let mut live = 0u64;
  for (blob_id, payload) in items {
    let offset = buf.len() as u64;
    let len = payload.len() as u32;
    let crc = crc32c(payload);
    buf.extend_from_slice(&blob_id.to_be_bytes());
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(&crc.to_be_bytes());
    buf.extend_from_slice(payload);
    live = live.saturating_add(u64::from(len));
    needles.push(PackedNeedleRef {
      blob_id: *blob_id,
      pack_id,
      offset,
      len,
    });
  }
  (buf, live, needles)
}

#[derive(Clone, Default)]
struct LeaseProbeObjStore {
  inner: MemObjStore,
  pause_batch_put: Rc<RefCell<Option<(AsyncGate, AsyncGate)>>>,
  pause_needle_get: Rc<RefCell<Option<(u64, AsyncGate, AsyncGate)>>>,
  fail_next_delete: Rc<Cell<bool>>,
}

impl ObjStore for LeaseProbeObjStore {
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
    if self.fail_next_delete.replace(false) {
      return Err(ObjErr::Protocol("injected pack delete failure".into()));
    }
    self.inner.delete(key, cond).await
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
    let paused = self.pause_batch_put.borrow_mut().take();
    if let Some((entered, release)) = paused {
      entered.open();
      release.wait().await;
    }
    let raw: Vec<(u64, &[u8])> = items.iter().map(|it| (it.blob_id, it.data)).collect();
    let (buf, live, needles) = build_volume(pack_id, &raw);
    let meta = self.inner.put(key, &buf, cond).await?;
    Ok(PackSealResult {
      meta,
      pack_id,
      live_bytes: live,
      needles,
    })
  }

  async fn get_packed_needle_at(
    &self,
    key: &ObjKey,
    needle: PackedNeedleRef,
  ) -> ObjResult<Vec<u8>> {
    let pause = {
      let mut st = self.pause_needle_get.borrow_mut();
      if st.as_ref().is_some_and(|(pid, ..)| *pid == needle.pack_id) {
        st.take()
      } else {
        None
      }
    };
    if let Some((_, entered, release)) = pause {
      entered.open();
      release.wait().await;
    }
    let len =
      u32::try_from(NEEDLE_HDR_LEN + needle.len as usize).map_err(|_| ObjErr::InvalidRange)?;
    let raw = self
      .inner
      .range_read(
        key,
        RangeSpec {
          off: needle.offset,
          len,
        },
      )
      .await?;
    let crc_bytes: [u8; 4] = raw
      .get(12..16)
      .and_then(|s| s.try_into().ok())
      .ok_or(ObjErr::InvalidRange)?;
    let expect_crc = u32::from_be_bytes(crc_bytes);
    let payload = raw.get(NEEDLE_HDR_LEN..).ok_or(ObjErr::InvalidRange)?;
    let actual_crc = crc32c(payload);
    assert_eq!(actual_crc, expect_crc);
    Ok(payload.to_vec())
  }

  async fn range_read_packed_needle_at(
    &self,
    key: &ObjKey,
    needle: PackedNeedleRef,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    let full = self.get_packed_needle_at(key, needle).await?;
    let (start, end) = range.resolve(full.len() as u64)?;
    Ok(full[start as usize..end as usize].to_vec())
  }

  async fn compact_packed_volume(
    &self,
    old_key: &ObjKey,
    new_key: &ObjKey,
    new_pack_id: u64,
    live_blob_ids: &[u64],
    cond: PutCond,
  ) -> ObjResult<Option<PackSealResult>> {
    let old = self.inner.get(old_key).await?;
    let mut off = VOLUME_HDR_LEN;
    let mut entries = Vec::new();
    while off < old.data.len() {
      let hdr = old
        .data
        .get(off..off + NEEDLE_HDR_LEN)
        .ok_or(ObjErr::Corrupt {
          expected: (off + NEEDLE_HDR_LEN) as u32,
          actual: old.data.len() as u32,
        })?;
      let Ok(bid_raw) = hdr[..8].try_into() else {
        return Err(ObjErr::InvalidRange);
      };
      let Ok(len_raw) = hdr[8..12].try_into() else {
        return Err(ObjErr::InvalidRange);
      };
      let blob_id = u64::from_be_bytes(bid_raw);
      let len = u32::from_be_bytes(len_raw) as usize;
      let start = off + NEEDLE_HDR_LEN;
      let payload = old.data.get(start..start + len).ok_or(ObjErr::Corrupt {
        expected: (start + len) as u32,
        actual: old.data.len() as u32,
      })?;
      entries.push((blob_id, payload.to_vec()));
      off = start + len;
    }
    let mut payloads = Vec::with_capacity(live_blob_ids.len());
    for &bid in live_blob_ids {
      let (_, data) = entries
        .iter()
        .find(|(id, _)| *id == bid)
        .ok_or(ObjErr::NotFound)?;
      payloads.push((bid, data.as_slice()));
    }
    let (buf, live, needles) = build_volume(new_pack_id, &payloads);
    let meta = self.inner.put(new_key, &buf, cond).await?;
    Ok(Some(PackSealResult {
      meta,
      pack_id: new_pack_id,
      live_bytes: live,
      needles,
    }))
  }
}

impl ObjStreamStore for LeaseProbeObjStore {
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

#[hio::test]
async fn gv1_21_backpressure_and_o1_waiter_cancel_release() -> Result<(), Box<dyn Error>> {
  let kv = MemKvStore::new();
  let obj = LeaseProbeObjStore::default();
  let plane = TenantPlane::new(kv.clone())?;
  plane.bootstrap_root(EngineMask::ALL).await?;
  let store = Rc::new(S3Store::new(kv, obj.clone())?);
  store.set_pack_batch_cfg(1024 * 1024, 50);
  // Allow at most 2 queued waiters and 20 KiB buffered wire bytes.
  store.set_pack_backpressure_cfg(2, 20 * 1024);

  let entered = AsyncGate::default();
  let release = AsyncGate::default();
  *obj.pause_batch_put.borrow_mut() = Some((entered.clone(), release.clone()));

  let s0 = Rc::clone(&store);
  let t0 = spawn_local(async move { s0.submit_packed_needle(101, vec![0x11_u8; 8192]).await });
  entered.wait().await;

  let s1 = Rc::clone(&store);
  let t1 = spawn_local(async move { s1.submit_packed_needle(102, vec![0x22_u8; 8192]).await });
  let s2 = Rc::clone(&store);
  let t2 = spawn_local(async move { s2.submit_packed_needle(103, vec![0x33_u8; 8192]).await });
  yield_now().await;

  // Byte budget rejects excess buffered wire bytes even while queue item slots remain.
  store.set_pack_backpressure_cfg(8, 20 * 1024);
  match store.submit_packed_needle(104, vec![0x44_u8; 8192]).await {
    Err(rejected) => assert_eq!(rejected.code(), S3ErrCode::ServiceUnavailable),
    Ok(other) => {
      return Err(format!("byte backpressure must reject excess waiter, got {other:?}").into());
    }
  }

  // Third concurrent queued item exceeds max_queue_items=2 and fails fast with ServiceUnavailable.
  store.set_pack_backpressure_cfg(2, 20 * 1024);
  match store.submit_packed_needle(104, vec![0x44_u8; 8192]).await {
    Err(rejected) => assert_eq!(rejected.code(), S3ErrCode::ServiceUnavailable),
    Ok(other) => {
      return Err(format!("backpressure must reject excess waiter, got {other:?}").into());
    }
  }

  // Aborting one queued waiter releases both its slot and byte budget in O(1).
  t1.abort();
  yield_now().await;
  let s3 = Rc::clone(&store);
  let t3 = spawn_local(async move { s3.submit_packed_needle(105, vec![0x55_u8; 8192]).await });
  yield_now().await;

  release.open();
  let r0 = timeout(Duration::from_secs(2), t0).await???;
  assert!(matches!(r0, PackSubmitResult::Packed { .. }));
  let r2 = timeout(Duration::from_secs(2), t2).await???;
  assert!(matches!(r2, PackSubmitResult::Packed { .. }));
  let r3 = timeout(Duration::from_secs(2), t3).await???;
  assert!(matches!(r3, PackSubmitResult::Packed { .. }));
  Ok(())
}

#[hio::test]
async fn gv1_21_concurrent_read_lease_and_background_compaction_schedule()
-> Result<(), Box<dyn Error>> {
  let kv = MemKvStore::new();
  let obj = LeaseProbeObjStore::default();
  let plane = TenantPlane::new(kv.clone())?;
  plane.bootstrap_root(EngineMask::ALL).await?;
  let (_, _, ak, sk) =
    setup_tenant_owner(&plane, "gv121", "gv121", b"secret-gv121-pack-lease-key").await;
  let stop = Shutdown::new();
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse()?,
    kv.clone(),
    obj.clone(),
    S3GatewayCfg {
      max_skew_secs: None,
      cleanup_sweep_interval: Some(Duration::from_millis(25)),
      ..S3GatewayCfg::default()
    },
    stop.clone(),
  )?;
  let addr = bound.local_addr()?;
  let host = addr.to_string();
  let creds = (ak.as_str(), sk.as_slice());
  bound.store().set_pack_batch_cfg(1024 * 1024, 5);
  let srv = spawn_local(async move { bound.serve().await });

  assert_eq!(
    send_signed(addr, &host, "PUT", "/pack-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let body_a = vec![0xaa_u8; 32 * 1024];
  let body_b = vec![0xbb_u8; 32 * 1024];
  let body_c = vec![0xcc_u8; 32 * 1024];
  let mut put_tasks = Vec::new();
  for (k, body) in [
    ("a.bin", body_a.clone()),
    ("b.bin", body_b),
    ("c.bin", body_c),
  ] {
    let (ak_c, sk_c, host_c) = (ak.clone(), sk.clone(), host.clone());
    put_tasks.push(spawn_local(async move {
      send_signed(
        addr,
        &host_c,
        "PUT",
        &format!("/pack-bkt/{k}"),
        (&ak_c, &sk_c),
        &[],
        &body,
      )
      .await
    }));
  }
  for t in put_tasks {
    assert_eq!(t.await?.status, 200);
  }

  // Obtain old pack_id while all 3 objects are live (100% live ratio).
  let (cs, ce) = pack_catalog_range();
  let cats = kv
    .scan(&KeyRange::forward(cs.clone(), ce.clone(), 16), None, None)
    .await?;
  assert_eq!(cats.len(), 1);
  let old_cat: PackCatalogRecord = icode::decode(&cats[0].val)?;
  let old_pack_id = old_cat.pack_id;

  // Pause an in-flight GET inside the old pack volume so its read lease is held before deletes.
  let get_entered = AsyncGate::default();
  let get_release = AsyncGate::default();
  *obj.pause_needle_get.borrow_mut() =
    Some((old_pack_id, get_entered.clone(), get_release.clone()));
  let (ak_g, sk_g, host_g) = (ak.clone(), sk.clone(), host.clone());
  let get_task = spawn_local(async move {
    send_signed(
      addr,
      &host_g,
      "GET",
      "/pack-bkt/a.bin",
      (&ak_g, &sk_g),
      &[],
      b"",
    )
    .await
  });
  get_entered.wait().await;

  assert_eq!(
    send_signed(addr, &host, "DELETE", "/pack-bkt/b.bin", creds, &[], b"")
      .await
      .status,
    204
  );
  assert_eq!(
    send_signed(addr, &host, "DELETE", "/pack-bkt/c.bin", creds, &[], b"")
      .await
      .status,
    204
  );

  // Background compaction sweep compacts old_pack_id while the active read lease is held.
  let mut new_pack_id = None;
  for _ in 0..40 {
    sleep(Duration::from_millis(25)).await;
    let cur_cats = kv
      .scan(&KeyRange::forward(cs.clone(), ce.clone(), 16), None, None)
      .await?;
    if cur_cats.len() == 1 {
      let rec: PackCatalogRecord = icode::decode(&cur_cats[0].val)?;
      if rec.pack_id != old_pack_id {
        new_pack_id = Some(rec.pack_id);
        break;
      }
    }
  }
  let Some(new_pack_id) = new_pack_id else {
    return Err("background sweep did not compact low-live pack".into());
  };
  let old_vol = ObjKey::parse(&format!("pack/{old_pack_id:016x}"))?;
  // Old volume MUST still exist while the active read lease is held!
  assert!(obj.head(&old_vol).await.is_ok());

  get_release.open();
  let resp = timeout(Duration::from_secs(2), get_task).await??;
  assert_eq!(resp.status, 200);
  assert_eq!(resp.body, body_a);

  // Background sweep flushes the deferred old pack GC once read leases drain.
  expire_retired_pack_intents(&kv).await;
  let mut reclaimed = false;
  for _ in 0..40 {
    sleep(Duration::from_millis(25)).await;
    if matches!(obj.head(&old_vol).await, Err(ObjErr::NotFound)) {
      reclaimed = true;
      break;
    }
  }
  assert!(
    reclaimed,
    "deferred old pack must be reclaimed after read lease ends"
  );

  // Also verify delete errors are surfaced cleanly rather than swallowed.
  assert!(
    kv.get(&pack_catalog_key(new_pack_id), None, None)
      .await?
      .is_some()
  );
  stop.trigger();
  timeout(Duration::from_secs(2), srv).await???;

  let cleanup_store = S3Store::new(kv.clone(), obj.clone())?;
  obj.fail_next_delete.set(true);
  cleanup_store
    .compact_packed_volume_by_id(new_pack_id)
    .await?;
  expire_retired_pack_intents(&kv).await;
  let err = cleanup_store
    .flush_retired_packs()
    .await
    .expect_err("failed pack physical delete must surface");
  assert_eq!(err.code(), S3ErrCode::InternalError);
  Ok(())
}
