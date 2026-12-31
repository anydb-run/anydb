//! OS2_02 layer-3 cancellation-safety and compaction-race regression tests.

mod common;
#[path = "os2_02_pack_race/fault_matrix.rs"]
mod fault_matrix;
#[path = "common/pack_intent.rs"]
mod pack_intent;

use core::{
  cell::{Cell, RefCell},
  error::Error as StdError,
  future::{Future, poll_fn},
  mem::take,
  task::{Poll, Waker},
  time::Duration,
};
use std::{net::SocketAddr, rc::Rc};

use anydb_base::crypto::sha256;
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::{
  ObjectCurrentRecord, PackCatalogRecord,
  key::{object_current_key, pack_backref_key, pack_catalog_key},
};
use anydb_s3_gateway::{
  PackSubmitResult, S3ErrCode, S3GatewayCfg, S3Store, bind_s3_gateway, checksum::SseKeyProvider,
};
use anydb_spi_kv::KvStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PackSealResult, PackWriteItem, PackedNeedleRef, PutCond, RangeSpec, StreamGetReq,
  StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{EngineId, EngineMask, Epoch, TenantId};
use anydb_tenant::TenantPlane;
use crc32c_simd::crc32c;
use fault_matrix::{copy_obj, del, get, put};
use hio::{Either, select, spawn_local, time::timeout, yield_now};

const VOLUME_MAGIC: &[u8; 8] = b"PKVOL001";
const VOLUME_HDR_LEN: usize = 16;
const NEEDLE_HDR_LEN: usize = 16;

fn corrupt(expected: u32, actual: u32) -> ObjErr {
  ObjErr::Corrupt { expected, actual }
}

async fn wait3<F: Future>(msg: &str, f: F) -> F::Output {
  timeout(Duration::from_secs(3), f).await.expect(msg)
}

#[derive(Clone, Default)]
struct AsyncGate(Rc<RefCell<GateState>>);

#[derive(Default)]
struct GateState {
  open: bool,
  wakers: Vec<Waker>,
}

impl AsyncGate {
  fn new() -> Self {
    Self::default()
  }

  fn open(&self) {
    let wake_li = {
      let mut st = self.0.borrow_mut();
      st.open = true;
      take(&mut st.wakers)
    };
    for waker in wake_li {
      waker.wake();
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

struct ParsedNeedle {
  blob_id: u64,
  crc: u32,
  payload_off: usize,
  len: usize,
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

fn parse_volume(raw: &[u8]) -> ObjResult<Vec<ParsedNeedle>> {
  if raw.len() < VOLUME_HDR_LEN || &raw[..8] != VOLUME_MAGIC {
    return Err(corrupt(VOLUME_HDR_LEN as u32, raw.len() as u32));
  }
  let mut out = Vec::new();
  let mut off = VOLUME_HDR_LEN;
  while off < raw.len() {
    if off + NEEDLE_HDR_LEN > raw.len() {
      return Err(corrupt((off + NEEDLE_HDR_LEN) as u32, raw.len() as u32));
    }
    let blob_id = u64::from_be_bytes(raw[off..off + 8].try_into().unwrap_or_default());
    let len = u32::from_be_bytes(raw[off + 8..off + 12].try_into().unwrap_or_default()) as usize;
    let crc = u32::from_be_bytes(raw[off + 12..off + 16].try_into().unwrap_or_default());
    let payload_off = off + NEEDLE_HDR_LEN;
    if payload_off + len > raw.len() {
      return Err(corrupt(len as u32, (raw.len() - payload_off) as u32));
    }
    out.push(ParsedNeedle {
      blob_id,
      crc,
      payload_off,
      len,
    });
    off = payload_off + len;
  }
  Ok(out)
}

fn decode_needle(raw: &[u8], needle: PackedNeedleRef) -> ObjResult<Vec<u8>> {
  let expect = NEEDLE_HDR_LEN + needle.len as usize;
  if raw.len() != expect {
    return Err(corrupt(expect as u32, raw.len() as u32));
  }
  let blob_id = u64::from_be_bytes(raw[..8].try_into().unwrap_or_default());
  if blob_id != needle.blob_id {
    return Err(ObjErr::NotFound);
  }
  let len = u32::from_be_bytes(raw[8..12].try_into().unwrap_or_default());
  let crc = u32::from_be_bytes(raw[12..16].try_into().unwrap_or_default());
  if len != needle.len {
    return Err(corrupt(needle.len, len));
  }
  let payload = &raw[NEEDLE_HDR_LEN..];
  let actual = crc32c(payload);
  if actual != crc {
    return Err(corrupt(crc, actual));
  }
  Ok(payload.to_vec())
}

/// Hookable single-core `!Send` object store for deterministic pack race tests.
#[derive(Clone, Default)]
struct PackRaceObjStore {
  inner: MemObjStore,
  batch_puts: Rc<Cell<u64>>,
  needle_gets: Rc<Cell<u64>>,
  pause_batch_put: Rc<RefCell<Option<(usize, AsyncGate, AsyncGate)>>>,
  pause_needle_get: Rc<RefCell<Vec<(u64, AsyncGate, AsyncGate)>>>,
  pause_compact: Rc<RefCell<Option<(AsyncGate, AsyncGate)>>>,
  fail_batch_put: Rc<RefCell<Option<ObjErr>>>,
  corrupt_next_needle_payload: Rc<Cell<bool>>,
}

impl PackRaceObjStore {
  async fn read_needle(&self, key: &ObjKey, needle: PackedNeedleRef) -> ObjResult<Vec<u8>> {
    let len = u32::try_from(NEEDLE_HDR_LEN + needle.len as usize).expect("fits u32");
    let spec = RangeSpec {
      off: needle.offset,
      len,
    };
    let raw = match self.inner.range_read(key, spec).await {
      Ok(raw) => raw,
      Err(ObjErr::InvalidRange) => {
        // A truncated volume surfaces as a short read when extracting the needle.
        let stored = self.inner.get(key).await?.data.len();
        let actual = stored.saturating_sub(needle.offset as usize) as u32;
        return Err(corrupt(len, actual));
      }
      Err(err) => return Err(err),
    };
    decode_needle(&raw, needle)
  }
}

impl ObjStore for PackRaceObjStore {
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
    let pause = {
      let mut st = self.pause_batch_put.borrow_mut();
      if st.as_ref().is_some_and(|(min_n, ..)| items.len() >= *min_n) {
        st.take()
      } else {
        None
      }
    };
    if let Some((_, entered, release)) = pause {
      entered.open();
      release.wait().await;
    }
    let fail = self.fail_batch_put.borrow_mut().take();
    if let Some(err) = fail {
      return Err(err);
    }
    self.batch_puts.set(self.batch_puts.get() + 1);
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
    self.needle_gets.set(self.needle_gets.get() + 1);
    let pause = {
      let mut st = self.pause_needle_get.borrow_mut();
      st.iter()
        .position(|(pid, ..)| *pid == needle.pack_id)
        .map(|idx| st.remove(idx))
    };
    if let Some((_, entered, release)) = pause {
      entered.open();
      release.wait().await;
    }
    let mut payload = self.read_needle(key, needle).await?;
    if self.corrupt_next_needle_payload.replace(false)
      && let Some(first) = payload.first_mut()
    {
      *first ^= 0xff;
    }
    Ok(payload)
  }

  async fn range_read_packed_needle_at(
    &self,
    key: &ObjKey,
    needle: PackedNeedleRef,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    let payload = self.get_packed_needle_at(key, needle).await?;
    let (start, end) = range.resolve(payload.len() as u64)?;
    Ok(payload[start as usize..end as usize].to_vec())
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
    let entries = parse_volume(&old.data)?;
    let mut payloads = Vec::with_capacity(live_blob_ids.len());
    for &blob_id in live_blob_ids {
      let Some(entry) = entries.iter().find(|e| e.blob_id == blob_id) else {
        return Err(ObjErr::NotFound);
      };
      let payload = &old.data[entry.payload_off..entry.payload_off + entry.len];
      let actual = crc32c(payload);
      if actual != entry.crc {
        return Err(corrupt(entry.crc, actual));
      }
      payloads.push((blob_id, payload.to_vec()));
    }
    let refs: Vec<(u64, &[u8])> = payloads.iter().map(|(id, d)| (*id, d.as_slice())).collect();
    let (buf, live, needles) = build_volume(new_pack_id, &refs);
    let meta = self.inner.put(new_key, &buf, cond).await?;
    let _ = self.inner.delete(old_key, DeleteCond::any()).await;
    let pause = self.pause_compact.borrow_mut().take();
    if let Some((entered, release)) = pause {
      entered.open();
      release.wait().await;
    }
    Ok(Some(PackSealResult {
      meta,
      pack_id: new_pack_id,
      live_bytes: live,
      needles,
    }))
  }
}

impl ObjStreamStore for PackRaceObjStore {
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

fn make_payload(seed: u8, len: usize) -> Vec<u8> {
  (0..len)
    .map(|i| seed.wrapping_add((i % 251) as u8).wrapping_mul(29))
    .collect()
}

fn volume_key(pack_id: u64) -> ObjKey {
  ObjKey::parse(&format!("pack/{pack_id:016x}")).expect("pack volume key")
}

async fn load_cur(kv: &MemKvStore, bucket_id: u64, key: &str) -> ObjectCurrentRecord {
  let ck = object_current_key(bucket_id, key);
  let raw = kv.get(&ck, None, None).await.expect("kv").expect("row");
  icode::decode(&raw).expect("decode ObjectCurrentRecord")
}

async fn load_catalog(kv: &MemKvStore, pack_id: u64) -> Option<PackCatalogRecord> {
  let ck = pack_catalog_key(pack_id);
  let raw = kv.get(&ck, None, None).await.expect("kv");
  raw.map(|r| icode::decode(&r).expect("decode PackCatalogRecord"))
}

struct Harness {
  kv: MemKvStore,
  obj: PackRaceObjStore,
  plane: TenantPlane<MemKvStore>,
  tid: TenantId,
  addr: SocketAddr,
  ak: String,
  sk: Vec<u8>,
  stop: Shutdown,
  srv: hio::JoinHandle<()>,
}

impl Harness {
  async fn start(
    name: &str,
    slug: &str,
    secret: &[u8],
    sse: bool,
    batch: Option<(usize, u64)>,
  ) -> Self {
    let kv = MemKvStore::new();
    let obj = PackRaceObjStore::default();
    let plane = TenantPlane::new(kv.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let (tid, _sess, ak, sk) = common::setup_tenant_owner(&plane, name, slug, secret).await;
    let provider =
      sse.then(|| SseKeyProvider::with_local_master_key(1, [0x42_u8; 32]).expect("sse"));
    let cfg = S3GatewayCfg {
      max_skew_secs: None,
      cleanup_sweep_interval: None,
      sse_key_provider: provider,
      ..S3GatewayCfg::default()
    };
    let stop = Shutdown::new();
    let bind_addr = "127.0.0.1:0".parse().expect("addr");
    let bound = bind_s3_gateway(bind_addr, kv.clone(), obj.clone(), cfg, stop.clone());
    let bound = bound.expect("bind");
    if let Some((target, ms)) = batch {
      bound.store().set_pack_batch_cfg(target, ms);
    }
    let addr = bound.local_addr().expect("local_addr");
    let srv = spawn_local(async move {
      let _ = bound.serve().await;
    });
    Self {
      kv,
      obj,
      plane,
      tid,
      addr,
      ak,
      sk,
      stop,
      srv,
    }
  }

  fn creds(&self) -> (&str, &[u8]) {
    (&self.ak, self.sk.as_slice())
  }

  fn spawn_put(
    &self,
    path: &'static str,
    hdrs: &'static [(&'static str, &'static str)],
    body: Vec<u8>,
  ) -> hio::JoinHandle<common::HttpResp> {
    let (addr, ak, sk) = (self.addr, self.ak.clone(), self.sk.clone());
    spawn_local(async move { put(addr, path, (&ak, &sk), hdrs, &body).await })
  }

  fn spawn_get(&self, path: String) -> hio::JoinHandle<common::HttpResp> {
    let (addr, ak, sk) = (self.addr, self.ak.clone(), self.sk.clone());
    spawn_local(async move { get(addr, &path, (&ak, &sk)).await })
  }

  async fn bucket(&self, bkt: &str) -> u64 {
    let path = format!("/{bkt}");
    let resp = put(self.addr, &path, self.creds(), &[], b"").await;
    assert_eq!(resp.status, 200, "create bucket {bkt} failed");
    let res = self
      .plane
      .resource_by_name(self.tid, "default", EngineId::S3.get(), bkt)
      .await
      .expect("res")
      .expect("bucket");
    res.resource_id
  }

  async fn shutdown(self) {
    self.stop.trigger();
    let _ = self.srv.await;
  }
}

#[hio::test]
async fn os2_02_pack_waiter_cancel_after_drain_releases_live_bytes() -> Result<(), Box<dyn StdError>>
{
  let kv = MemKvStore::new();
  let obj = PackRaceObjStore::default();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let store = Rc::new(S3Store::new(kv.clone(), obj.clone()).expect("store"));
  store.set_pack_batch_cfg(64 * 1024, 500);

  let entered = AsyncGate::new();
  let release = AsyncGate::new();
  *obj.pause_batch_put.borrow_mut() = Some((2, entered.clone(), release.clone()));

  let needle_len = 24 * 1024_usize;
  let data_a = make_payload(11, needle_len);
  let data_b = make_payload(22, needle_len);

  let s1 = store.clone();
  let task_a = spawn_local(async move { s1.submit_packed_needle(101, data_a).await });
  yield_now().await;

  let cancel_b = AsyncGate::new();
  let s2 = store.clone();
  let cb = cancel_b.clone();
  let task_b = spawn_local(async move {
    let fut = s2.submit_packed_needle(102, data_b);
    let cancel = cb.wait();
    match select(fut, cancel).await {
      Either::Left(res) => Some(res),
      Either::Right(()) => None,
    }
  });

  // Both needles were drained into put_packed_batch; drop waiter B mid-seal.
  wait3("drain entered", entered.wait()).await;
  cancel_b.open();
  assert!(
    wait3("task_b join", task_b)
      .await
      .expect("task_b")
      .is_none(),
    "waiter B must cancel before seal finishes"
  );

  release.open();
  let res_a = wait3("task_a", task_a)
    .await
    .expect("task_a join")
    .expect("waiter A packed");
  let (pack_id, len) = match res_a {
    PackSubmitResult::Packed { pack_id, len, .. } => (pack_id, len),
    other => return Err(format!("expected packed outcome, got {other:?}").into()),
  };
  assert_eq!(len as usize, needle_len);

  // Orphaned needle B must already be subtracted so live_byte matches only needle A.
  let cat = load_catalog(&kv, pack_id).await.expect("catalog");
  assert_eq!(cat.live_byte, needle_len as u64);

  // Releasing the single surviving needle drops PackCatalogRecord and deletes the volume.
  store
    .release_packed_needle(Some((pack_id, u64::from(len))))
    .await;
  assert!(load_catalog(&kv, pack_id).await.is_none());
  pack_intent::expire_retired_pack_intents(&kv).await;
  store
    .flush_retired_packs()
    .await
    .expect("flush retired pack");
  assert!(matches!(
    obj.head(&volume_key(pack_id)).await,
    Err(ObjErr::NotFound)
  ));
  Ok(())
}

#[hio::test]
async fn os2_02_pack_leader_cancel_after_drain_does_not_hang_waiters() {
  let kv = MemKvStore::new();
  let obj = PackRaceObjStore::default();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let store = Rc::new(S3Store::new(kv.clone(), obj.clone()).expect("store"));
  store.set_pack_batch_cfg(64 * 1024, 20);

  let entered = AsyncGate::new();
  let release = AsyncGate::new();
  *obj.pause_batch_put.borrow_mut() = Some((2, entered.clone(), release.clone()));

  let needle_len = 24 * 1024_usize;
  let cancel_leader = AsyncGate::new();

  let s1 = store.clone();
  let cl = cancel_leader.clone();
  let d1 = make_payload(1, needle_len);
  let task_leader = spawn_local(async move {
    let fut = s1.submit_packed_needle(201, d1);
    let cancel = cl.wait();
    match select(fut, cancel).await {
      Either::Left(res) => Some(res),
      Either::Right(()) => None,
    }
  });
  yield_now().await;

  let s2 = store.clone();
  let d2 = make_payload(2, needle_len);
  let task_waiter = spawn_local(async move { s2.submit_packed_needle(202, d2).await });

  wait3("leader entered put_packed_batch", entered.wait()).await;

  // Enqueue a third submission after drain_chunk took the first batch, then cancel leader.
  let s3 = store.clone();
  let d3 = make_payload(3, needle_len);
  let task_next = spawn_local(async move { s3.submit_packed_needle(203, d3).await });

  cancel_leader.open();
  assert!(
    wait3("leader join", task_leader)
      .await
      .expect("leader")
      .is_none()
  );

  // Drained waiter B must wake promptly with ServiceUnavailable instead of spinning forever.
  let w2_res = wait3("waiter B must not hang", task_waiter)
    .await
    .expect("waiter B join");
  let err = w2_res.expect_err("drained waiter fails cleanly on leader cancel");
  assert_eq!(err.code(), S3ErrCode::ServiceUnavailable);

  // Post-drain submission acquires leadership cleanly and succeeds.
  release.open();
  let w3_res = wait3("next waiter must acquire leadership", task_next)
    .await
    .expect("next waiter join")
    .expect("next waiter packed");
  assert!(matches!(w3_res, PackSubmitResult::Packed { .. }));
}

#[hio::test]
async fn os2_02_pack_copy_object_vs_compaction_race() {
  let h = Harness::start(
    "cp-race",
    "cprace",
    b"secret-cp-race",
    false,
    Some((1024 * 1024, 30)),
  )
  .await;
  let addr = h.addr;
  let creds = h.creds();
  let src_bid = h.bucket("race-src").await;
  let dst_bid = h.bucket("race-dst").await;

  let keep_body = make_payload(31, 20 * 1024);
  let drop_body = make_payload(41, 20 * 1024);
  let t1 = h.spawn_put("/race-src/keep.bin", &[], keep_body.clone());
  let t2 = h.spawn_put("/race-src/drop.bin", &[], drop_body.clone());
  assert_eq!(t1.await.expect("put keep").status, 200);
  assert_eq!(t2.await.expect("put drop").status, 200);

  let old_pack = load_cur(&h.kv, src_bid, "keep.bin")
    .await
    .blob_ref
    .expect("bref")
    .pack_id;
  assert_eq!(del(addr, "/race-src/drop.bin", creds).await.status, 204);

  let entered = AsyncGate::new();
  let release = AsyncGate::new();
  *h.obj.pause_compact.borrow_mut() = Some((entered.clone(), release.clone()));

  let compactor = S3Store::new(h.kv.clone(), h.obj.clone()).expect("compactor");
  let compact_fut =
    spawn_local(async move { compactor.compact_packed_volume_by_id(old_pack).await });
  wait3("compaction reached KV commit", entered.wait()).await;

  // Run CopyObject concurrently against compaction's KV transaction commit.
  release.open();
  let (cp_resp, cpct_res) = hio::join(
    copy_obj(addr, "/race-dst/copied.bin", "/race-src/keep.bin", creds),
    compact_fut,
  )
  .await;
  assert_eq!(cp_resp.status, 200, "copy failed: {}", cp_resp.body_str());
  let new_pack = cpct_res
    .expect("compact join")
    .expect("compact ok")
    .expect("compacted new pack");
  assert_ne!(new_pack, old_pack);
  assert!(load_catalog(&h.kv, old_pack).await.is_none());

  let copied = load_cur(&h.kv, dst_bid, "copied.bin").await;
  let copied_bref = copied.blob_ref.expect("copied bref");
  assert!(copied_bref.packed);
  assert_eq!(copied_bref.pack_id, new_pack);
  assert!(
    h.kv
      .get(
        &pack_backref_key(dst_bid, new_pack, copied_bref.blob_id),
        None,
        None
      )
      .await
      .expect("kv")
      .is_some(),
    "PackBackRef must point to new_pack"
  );
  let new_cat = load_catalog(&h.kv, new_pack).await.expect("new catalog");
  assert_eq!(new_cat.live_byte, 20 * 1024);

  let got = get(addr, "/race-dst/copied.bin", creds).await;
  assert_eq!(got.status, 200);
  assert_eq!(sha256(&got.body), sha256(&keep_body));
  h.shutdown().await;
}

#[hio::test]
async fn os2_02_pack_historical_version_get_retries_after_compaction() {
  let h = Harness::start(
    "ver-retry",
    "verretry",
    b"secret-ver-retry",
    true,
    Some((1024 * 1024, 30)),
  )
  .await;
  let addr = h.addr;
  let creds = h.creds();
  let bid = h.bucket("ver-bkt").await;

  let ver_xml = br#"<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>"#;
  assert_eq!(
    put(addr, "/ver-bkt?versioning", creds, &[], ver_xml)
      .await
      .status,
    200
  );

  let plain_v1 = make_payload(51, 20 * 1024);
  let enc_v1 = make_payload(61, 20 * 1024);
  let trash = make_payload(71, 20 * 1024);
  let t1 = h.spawn_put("/ver-bkt/plain.bin", &[], plain_v1.clone());
  const SSE_HDR: &[(&str, &str)] = &[("x-amz-server-side-encryption", "AES256")];
  let t2 = h.spawn_put("/ver-bkt/enc.bin", SSE_HDR, enc_v1.clone());
  let t3 = h.spawn_put("/ver-bkt/trash.bin", &[], trash);
  let r1 = t1.await.expect("t1");
  let r2 = t2.await.expect("t2");
  let r3 = t3.await.expect("t3");
  assert_eq!(r1.status, 200);
  assert_eq!(r2.status, 200);
  assert_eq!(r3.status, 200);

  let plain_vid1 = r1
    .header("x-amz-version-id")
    .expect("plain v1 id")
    .to_owned();
  let enc_vid1 = r2.header("x-amz-version-id").expect("enc v1 id").to_owned();
  let old_pack = load_cur(&h.kv, bid, "plain.bin")
    .await
    .blob_ref
    .expect("bref")
    .pack_id;

  // Overwrite both objects so v1 becomes historical, and delete trash so P1 compacts.
  for (path, body) in [
    ("/ver-bkt/plain.bin", b"v2-inline".as_slice()),
    ("/ver-bkt/enc.bin", b"enc-v2-inline".as_slice()),
  ] {
    assert_eq!(put(addr, path, creds, &[], body).await.status, 200);
  }
  assert_eq!(del(addr, "/ver-bkt/trash.bin", creds).await.status, 204);

  // Pause both historical plaintext and encrypted GETs on old_pack, compact, then resume.
  let entered1 = AsyncGate::new();
  let entered2 = AsyncGate::new();
  let release = AsyncGate::new();
  *h.obj.pause_needle_get.borrow_mut() = vec![
    (old_pack, entered1.clone(), release.clone()),
    (old_pack, entered2.clone(), release.clone()),
  ];
  let get_plain_v1 = h.spawn_get(format!("/ver-bkt/plain.bin?versionId={plain_vid1}"));
  let get_enc_v1 = h.spawn_get(format!("/ver-bkt/enc.bin?versionId={enc_vid1}"));
  wait3(
    "both historical GETs paused on old_pack",
    hio::join(entered1.wait(), entered2.wait()),
  )
  .await;

  let compactor = S3Store::new(h.kv.clone(), h.obj.clone()).expect("compactor");
  let new_pack = compactor
    .compact_packed_volume_by_id(old_pack)
    .await
    .expect("compact")
    .expect("new pack");
  assert_ne!(new_pack, old_pack);

  release.open();
  let (plain_join, enc_join) = hio::join(get_plain_v1, get_enc_v1).await;
  for (label, join, expected) in [
    ("plain", plain_join, &plain_v1),
    ("encrypted", enc_join, &enc_v1),
  ] {
    let resp = join.expect(label);
    assert_eq!(
      resp.status,
      200,
      "historical {label} GET failed: {}",
      resp.body_str()
    );
    assert_eq!(sha256(&resp.body), sha256(expected));
  }
  h.shutdown().await;
}
