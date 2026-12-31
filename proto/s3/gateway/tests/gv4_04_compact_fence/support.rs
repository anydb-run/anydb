//! Shared fixture for `GV4_17` S3 compaction fencing and lease renewal tests.

use core::{
  cell::RefCell,
  error::Error,
  future::{Future, poll_fn},
  mem::take,
  pin::Pin,
  task::{Poll, Waker},
};
use std::{net::SocketAddr, rc::Rc};

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::{
  PackCatalogRecord,
  key::{
    OBJ_CLEANUP_PENDING, OBJ_PREFIX, decode_pack_obj_ref_key, pack_catalog_key, pack_catalog_range,
    pack_obj_ref_pack_range,
  },
};
use anydb_s3_gateway::{S3GatewayCfg, bind_s3_gateway, provision_s3_credential};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn,
  LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PackSealResult, PackWriteItem, PackedNeedleRef, PutCond, RangeSpec, StreamGetReq,
  StreamPutInit, UnsupportedPinned,
};
use anydb_spi_tenant::{AuthSession, CapMask, TriggerCtx};
use anydb_spi_type::{DeadlineMs, EngineId, EngineMask, Epoch, HlcTs, PrincipalId, TenantId};
use anydb_tenant::TenantPlane;
use crc32c_simd::crc32c;
use hio::{
  JoinHandle, spawn_local,
  time::{reset_wall_clock, try_set_wall_clock_us},
};
use icode::{Decode, Encode};

use crate::common::send_signed;

const CLEANUP_KIND_PACK_TARGET: u8 = 3;
pub(super) const RETIRED_PACK_GRACE_MS: u64 = 120_000;
pub(super) const INJECTED_KV_DELAY_MS: u64 = 2;
pub(super) const SIMULATED_BATCH_STEP_MS: u64 = 2_000;
const VOLUME_MAGIC: &[u8; 8] = b"PKVOL001";
const VOLUME_HDR_LEN: usize = 16;
const NEEDLE_HDR_LEN: usize = 16;

#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub(super) struct CompactTargetMirror {
  pub(super) target_pack_id: u64,
  pub(super) writer_id: u64,
  pub(super) created_ms: u64,
  pub(super) total_byte: u64,
  pub(super) needle_li: Vec<(u64, u64, u32)>,
  pub(super) counted_blob_li: Vec<u64>,
  pub(super) generation: u64,
}

pub(super) fn compact_target_key(old_pack_id: u64) -> Vec<u8> {
  let mut key = Vec::with_capacity(3 + 8);
  key.extend_from_slice(&[OBJ_PREFIX, OBJ_CLEANUP_PENDING, CLEANUP_KIND_PACK_TARGET]);
  key.extend_from_slice(&old_pack_id.to_be_bytes());
  key
}

fn is_compact_target_key(key: &[u8]) -> bool {
  key.starts_with(&[OBJ_PREFIX, OBJ_CLEANUP_PENDING, CLEANUP_KIND_PACK_TARGET])
}

/// Pins the reactor wall clock to an injected epoch and restores it on drop.
pub(super) struct WallClockPin;

impl WallClockPin {
  pub(super) fn pin_ms(ms: u64) -> Self {
    set_wall_clock_ms(ms);
    Self
  }
}

impl Drop for WallClockPin {
  fn drop(&mut self) {
    reset_wall_clock();
  }
}

pub(super) fn set_wall_clock_ms(ms: u64) {
  try_set_wall_clock_us(ms.saturating_mul(1_000)).expect("set wall clock");
}

/// One-shot gate that parks an awaiting task until [`AsyncGate::open`] is called.
#[derive(Clone, Default)]
pub(super) struct AsyncGate(Rc<RefCell<GateState>>);

#[derive(Default)]
struct GateState {
  open: bool,
  wakers: Vec<Waker>,
}

impl AsyncGate {
  pub(super) fn open(&self) {
    let wakers = {
      let mut st = self.0.borrow_mut();
      st.open = true;
      take(&mut st.wakers)
    };
    for waker in wakers {
      waker.wake();
    }
  }

  pub(super) async fn wait(&self) {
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

type BatchHook = Rc<dyn Fn() -> Pin<Box<dyn Future<Output = ()>>>>;

#[derive(Default)]
struct FenceKvState {
  pre_commit_pause: Option<(AsyncGate, AsyncGate)>,
  batch_hook: Option<BatchHook>,
}

/// Minimal KV wrapper that pauses or observes compaction batch transactions.
#[derive(Clone)]
pub(super) struct FenceKvStore {
  inner: MemKvStore,
  st: Rc<RefCell<FenceKvState>>,
}

impl FenceKvStore {
  fn new(inner: MemKvStore) -> Self {
    Self {
      inner,
      st: Rc::new(RefCell::new(FenceKvState::default())),
    }
  }

  pub(super) fn arm_pre_commit_pause(&self, entered: AsyncGate, release: AsyncGate) {
    self.st.borrow_mut().pre_commit_pause = Some((entered, release));
  }

  pub(super) fn set_batch_hook(&self, hook: Option<BatchHook>) {
    self.st.borrow_mut().batch_hook = hook;
  }
}

pub(super) struct FenceKvTxn {
  inner: MemKvTxn,
  st: Rc<RefCell<FenceKvState>>,
  target_write: bool,
  other_write: bool,
}

impl KvTxn for FenceKvTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.track_write(&key);
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.track_write(&key);
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.track_write(&key);
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.track_write(&key);
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    let compact_batch = self.target_write && self.other_write;
    let pause = if compact_batch {
      self.st.borrow_mut().pre_commit_pause.take()
    } else {
      None
    };
    let hook = if compact_batch {
      self.st.borrow().batch_hook.clone()
    } else {
      None
    };
    if let Some((entered, release)) = pause {
      entered.open();
      release.wait().await;
    }
    let res = self.inner.commit(fence_li, deadline).await?;
    if let Some(hook) = hook {
      hook().await;
    }
    Ok(res)
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl FenceKvTxn {
  fn track_write(&mut self, key: &[u8]) {
    if is_compact_target_key(key) {
      self.target_write = true;
    } else {
      self.other_write = true;
    }
  }
}

impl KvStore for FenceKvStore {
  type Txn = FenceKvTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(FenceKvTxn {
      inner: self.inner.begin(deadline).await?,
      st: Rc::clone(&self.st),
      target_write: false,
      other_write: false,
    })
  }
}

impl CdcSource for FenceKvStore {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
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

/// Object backend that stores and compacts packed volumes with per-needle locators.
#[derive(Clone, Default)]
pub(super) struct PackObj {
  inner: MemObjStore,
}

impl ObjStore for PackObj {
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
    assert_eq!(crc32c(payload), expect_crc);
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
        .ok_or(ObjErr::InvalidRange)?;
      let bid_raw: [u8; 8] = hdr[..8].try_into().map_err(|_| ObjErr::InvalidRange)?;
      let len_raw: [u8; 4] = hdr[8..12].try_into().map_err(|_| ObjErr::InvalidRange)?;
      let blob_id = u64::from_be_bytes(bid_raw);
      let len = u32::from_be_bytes(len_raw) as usize;
      let start = off + NEEDLE_HDR_LEN;
      let payload = old
        .data
        .get(start..start + len)
        .ok_or(ObjErr::InvalidRange)?;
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

impl ObjStreamStore for PackObj {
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

async fn setup_owner(
  kv: &FenceKvStore,
  name: &str,
  slug: &str,
  secret: &[u8],
) -> Result<(String, Vec<u8>), Box<dyn Error>> {
  let plane = TenantPlane::new(kv.clone())?;
  plane.bootstrap_root(EngineMask::ALL).await?;
  let meta = plane
    .create_tenant(TenantId::ROOT, TenantId::ROOT, name, Some(slug))
    .await?;
  let tid = TenantId::new(meta.tenant_id).ok_or("valid tid")?;
  let admin = AuthSession {
    tenant_id: tid,
    principal_id: PrincipalId::new(1).ok_or("valid p1")?,
    engine_id: EngineId::S3,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  };
  let p = plane
    .create_principal(&admin, &format!("{name}-owner"), CapMask::ALL)
    .await?;
  let (ak, _) = provision_s3_credential(&plane, &admin, p.principal_id, secret).await?;
  Ok((ak, secret.to_vec()))
}

pub(super) fn make_payload(seed: u8, len: usize) -> Vec<u8> {
  (0..len)
    .map(|idx| seed.wrapping_add((idx % 251) as u8))
    .collect()
}

pub(super) fn pack_vol_key(pack_id: u64) -> ObjKey {
  ObjKey::parse(&format!("pack/{pack_id:016x}")).expect("pack obj key")
}

pub(super) async fn load_catalog(kv: &FenceKvStore, pack_id: u64) -> Option<PackCatalogRecord> {
  let raw = kv
    .get(&pack_catalog_key(pack_id), None, None)
    .await
    .expect("get catalog")?;
  Some(icode::decode(&raw).expect("decode catalog"))
}

pub(super) async fn list_catalogs_wide(kv: &FenceKvStore) -> Vec<PackCatalogRecord> {
  let (mut cursor, end) = pack_catalog_range();
  let mut out = Vec::new();
  loop {
    let pairs = kv
      .scan(
        &KeyRange::forward(cursor.clone(), end.clone(), 256),
        None,
        None,
      )
      .await
      .expect("scan catalogs");
    let full = pairs.len() >= 256;
    let next = pairs.last().map(|pair| pair.key.clone());
    for pair in pairs {
      out.push(icode::decode::<PackCatalogRecord>(&pair.val).expect("decode catalog"));
    }
    let Some(mut next) = next.filter(|_| full) else {
      break;
    };
    next.push(0);
    cursor = next;
  }
  out
}

pub(super) async fn list_pack_ref_keys_wide(kv: &FenceKvStore, pack_id: u64) -> Vec<String> {
  let (mut cursor, end) = pack_obj_ref_pack_range(pack_id);
  let mut out = Vec::new();
  loop {
    let pairs = kv
      .scan(
        &KeyRange::forward(cursor.clone(), end.clone(), 512),
        None,
        None,
      )
      .await
      .expect("scan pack refs");
    let full = pairs.len() >= 512;
    let next = pairs.last().map(|pair| pair.key.clone());
    for pair in pairs {
      if let Some((_, _, _, _, key)) = decode_pack_obj_ref_key(&pair.key) {
        out.push(key);
      }
    }
    let Some(mut next) = next.filter(|_| full) else {
      break;
    };
    next.push(0);
    cursor = next;
  }
  out
}

pub(super) async fn put_obj(
  addr: SocketAddr,
  host: &str,
  creds: (&str, &[u8]),
  path: &str,
  body: &[u8],
) {
  assert_eq!(
    send_signed(addr, host, "PUT", path, creds, &[], body)
      .await
      .status,
    200
  );
}

pub(super) async fn copy_obj(
  addr: SocketAddr,
  host: &str,
  creds: (&str, &[u8]),
  dest: &str,
  source: &str,
) {
  let resp = send_signed(
    addr,
    host,
    "PUT",
    dest,
    creds,
    &[("x-amz-copy-source", source)],
    b"",
  )
  .await;
  assert_eq!(resp.status, 200);
}

pub(super) async fn start_stack(
  name: &'static str,
  batch_bytes: usize,
  coalesce_ms: u64,
) -> Result<
  (
    FenceKvStore,
    PackObj,
    SocketAddr,
    String,
    String,
    Vec<u8>,
    Shutdown,
    JoinHandle<()>,
  ),
  Box<dyn Error>,
> {
  let kv = FenceKvStore::new(MemKvStore::new());
  let obj = PackObj::default();
  let secret = format!("secret-{name}");
  let (ak, sk) = setup_owner(&kv, name, name, secret.as_bytes()).await?;
  let stop = Shutdown::new();
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse()?,
    kv.clone(),
    obj.clone(),
    S3GatewayCfg {
      max_skew_secs: None,
      cleanup_sweep_interval: None,
      ..S3GatewayCfg::default()
    },
    stop.clone(),
  )?;
  bound.store().set_pack_batch_cfg(batch_bytes, coalesce_ms);
  let addr = bound.local_addr()?;
  let host = addr.to_string();
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  Ok((kv, obj, addr, host, ak, sk, stop, srv))
}
