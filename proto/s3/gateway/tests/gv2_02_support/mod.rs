//! Shared mock `ObjStore` and transaction-gated `KvStore` harness for `GV2_02` tests.

use core::{
  cell::RefCell,
  error::Error,
  future::{Future, poll_fn},
  mem::take,
  task::{Poll, Waker},
};
use std::{collections::VecDeque, rc::Rc};

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_mock_obj::MemObjStore;
use anydb_obj_s3::{
  PackCatalogRecord,
  key::{
    OBJ_CLEANUP_PENDING, OBJ_PACK_CATALOG, OBJ_PREFIX, decode_pack_obj_ref_key, pack_catalog_key,
    pack_catalog_range, pack_obj_ref_pack_range,
  },
};
use anydb_s3_gateway::{meta::WriteIntentRecord, provision_s3_credential};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
  WriteOp,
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

const VOLUME_MAGIC: &[u8; 8] = b"PKVOL001";
const VOLUME_HDR_LEN: usize = 16;
const NEEDLE_HDR_LEN: usize = 16;
const CLEANUP_KIND_PACK: u8 = 2;

#[derive(Clone, Default)]
pub(crate) struct AsyncGate(Rc<RefCell<GateState>>);

#[derive(Default)]
struct GateState {
  open: bool,
  wakers: Vec<Waker>,
}

impl AsyncGate {
  pub(crate) fn open(&self) {
    let wakers = {
      let mut st = self.0.borrow_mut();
      st.open = true;
      take(&mut st.wakers)
    };
    for w in wakers {
      w.wake();
    }
  }

  pub(crate) async fn wait(&self) {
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
pub(crate) struct PackTestObj {
  pub(crate) inner: MemObjStore,
  pub(crate) pause_needle_get: Rc<RefCell<Option<(u64, AsyncGate, AsyncGate)>>>,
  pub(crate) pause_compact: Rc<RefCell<Option<(AsyncGate, AsyncGate)>>>,
}

impl ObjStore for PackTestObj {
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
    let pause = self.pause_compact.borrow_mut().take();
    if let Some((entered, release)) = pause {
      entered.open();
      release.wait().await;
    }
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

impl ObjStreamStore for PackTestObj {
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

#[derive(Default)]
struct GateKvState {
  batch1_done: Option<AsyncGate>,
  allow_batch2: Option<AsyncGate>,
  paused_new_pack_id: Option<u64>,
  fail_second_unsealed: bool,
  unsealed_commits: usize,
  pre_commit_pause: Option<(AsyncGate, AsyncGate)>,
  target_get_pause: Option<(AsyncGate, AsyncGate)>,
  begin_fail_li: VecDeque<KvErr>,
}

#[derive(Clone)]
pub(crate) struct GateKvStore {
  inner: MemKvStore,
  st: Rc<RefCell<GateKvState>>,
}

impl GateKvStore {
  pub(crate) fn new(inner: MemKvStore) -> Self {
    Self {
      inner,
      st: Rc::new(RefCell::new(GateKvState::default())),
    }
  }

  pub(crate) fn arm_batch_gap(&self, batch1_done: AsyncGate, allow_batch2: AsyncGate) {
    let mut s = self.st.borrow_mut();
    s.batch1_done = Some(batch1_done);
    s.allow_batch2 = Some(allow_batch2);
    s.paused_new_pack_id = None;
  }

  pub(crate) fn paused_new_pack_id(&self) -> u64 {
    self
      .st
      .borrow()
      .paused_new_pack_id
      .expect("paused new pack id")
  }

  pub(crate) fn arm_second_batch_failure(&self) {
    let mut s = self.st.borrow_mut();
    s.fail_second_unsealed = true;
    s.unsealed_commits = 0;
  }

  pub(crate) fn clear_batch_failure(&self) {
    self.st.borrow_mut().fail_second_unsealed = false;
  }

  pub(crate) fn arm_pre_commit_pause(&self, entered: AsyncGate, release: AsyncGate) {
    self.st.borrow_mut().pre_commit_pause = Some((entered, release));
  }

  pub(crate) fn arm_target_get_pause(&self, entered: AsyncGate, release: AsyncGate) {
    self.st.borrow_mut().target_get_pause = Some((entered, release));
  }

  pub(crate) fn arm_begin_failures(&self, errs: impl IntoIterator<Item = KvErr>) {
    self.st.borrow_mut().begin_fail_li.extend(errs);
  }
}

pub(crate) struct GateKvTxn {
  inner: MemKvTxn,
  st: Rc<RefCell<GateKvState>>,
  unsealed_new_pack_id: Option<u64>,
  compact_target_write: bool,
  other_write: bool,
}

impl KvTxn for GateKvTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    if key.starts_with(&[OBJ_PREFIX, OBJ_CLEANUP_PENDING, 3]) {
      let pause = self.st.borrow_mut().target_get_pause.take();
      if let Some((entered, release)) = pause {
        entered.open();
        release.wait().await;
      }
    }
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
    if key.starts_with(&[OBJ_PREFIX, OBJ_PACK_CATALOG])
      && let Ok(cat) = icode::decode::<PackCatalogRecord>(&val)
      && !cat.sealed
    {
      self.unsealed_new_pack_id = Some(cat.pack_id);
    }
    if key.starts_with(&[OBJ_PREFIX, OBJ_CLEANUP_PENDING, 3]) {
      self.compact_target_write = true;
    } else {
      self.other_write = true;
    }
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if key.starts_with(&[OBJ_PREFIX, OBJ_CLEANUP_PENDING, 3]) {
      self.compact_target_write = true;
    } else {
      self.other_write = true;
    }
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    if key.starts_with(&[OBJ_PREFIX, OBJ_CLEANUP_PENDING, 3]) {
      self.compact_target_write = true;
    } else {
      self.other_write = true;
    }
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if key.starts_with(&[OBJ_PREFIX, OBJ_CLEANUP_PENDING, 3]) {
      self.compact_target_write = true;
    } else {
      self.other_write = true;
    }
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
    let unsealed = self.unsealed_new_pack_id.is_some();
    let batch_txn = unsealed || (self.compact_target_write && self.other_write);
    let fail_second = batch_txn && {
      let s = self.st.borrow();
      s.fail_second_unsealed && s.unsealed_commits >= 1
    };
    if fail_second {
      let _ = self.inner.rollback().await;
      return Err(KvErr::Internal(
        "injected second unsealed batch failure".into(),
      ));
    }
    let pause = if batch_txn {
      self.st.borrow_mut().pre_commit_pause.take()
    } else {
      None
    };
    if let Some((entered, release)) = pause {
      entered.open();
      release.wait().await;
    }
    let res = self.inner.commit(fence_li, deadline).await?;
    let gate_pair = {
      let mut s = self.st.borrow_mut();
      if batch_txn {
        s.unsealed_commits = s.unsealed_commits.saturating_add(1);
      }
      if let Some(pid) = self.unsealed_new_pack_id {
        let pair = s.batch1_done.take().zip(s.allow_batch2.take());
        if pair.is_some() {
          s.paused_new_pack_id = Some(pid);
        }
        pair
      } else {
        None
      }
    };
    if let Some((done, allow)) = gate_pair {
      done.open();
      allow.wait().await;
    }
    Ok(res)
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for GateKvStore {
  type Txn = GateKvTxn;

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
    if let Some(err) = self.st.borrow_mut().begin_fail_li.pop_front() {
      return Err(err);
    }
    Ok(GateKvTxn {
      inner: self.inner.begin(deadline).await?,
      st: Rc::clone(&self.st),
      unsealed_new_pack_id: None,
      compact_target_write: false,
      other_write: false,
    })
  }
}

impl CdcSource for GateKvStore {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

pub(crate) async fn setup_owner(
  kv: &GateKvStore,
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

pub(crate) fn make_payload(seed: u8, len: usize) -> Vec<u8> {
  (0..len)
    .map(|idx| seed.wrapping_add((idx % 251) as u8))
    .collect()
}

pub(crate) fn pack_vol_key(pack_id: u64) -> ObjKey {
  ObjKey::parse(&format!("pack/{pack_id:016x}")).expect("pack obj key")
}

pub(crate) async fn load_catalog(kv: &GateKvStore, pack_id: u64) -> Option<PackCatalogRecord> {
  let raw = kv
    .get(&pack_catalog_key(pack_id), None, None)
    .await
    .expect("get catalog")?;
  Some(icode::decode(&raw).expect("decode catalog"))
}

pub(crate) async fn list_all_catalogs(kv: &GateKvStore) -> Vec<PackCatalogRecord> {
  let (cs, ce) = pack_catalog_range();
  kv.scan(&KeyRange::forward(cs, ce, 64), None, None)
    .await
    .expect("scan catalogs")
    .into_iter()
    .map(|p| icode::decode(&p.val).expect("decode catalog"))
    .collect()
}

pub(crate) async fn list_pack_ref_keys(kv: &GateKvStore, pack_id: u64) -> Vec<String> {
  let (rs, re) = pack_obj_ref_pack_range(pack_id);
  kv.scan(&KeyRange::forward(rs, re, 512), None, None)
    .await
    .expect("scan pack refs")
    .into_iter()
    .filter_map(|pair| decode_pack_obj_ref_key(&pair.key).map(|(_, _, _, _, key)| key))
    .collect()
}

pub(crate) async fn list_retired_pack_intents(kv: &GateKvStore) -> Vec<WriteIntentRecord> {
  let start = vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, CLEANUP_KIND_PACK];
  let end = vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, CLEANUP_KIND_PACK + 1];
  kv.scan(&KeyRange::forward(start, end, 64), None, None)
    .await
    .expect("scan retired packs")
    .into_iter()
    .map(|p| icode::decode(&p.val).expect("decode retired intent"))
    .collect()
}

pub(crate) async fn expire_retired_pack_intents(kv: &GateKvStore) {
  let start = vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, CLEANUP_KIND_PACK];
  let end = vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, CLEANUP_KIND_PACK + 1];
  let pairs = kv
    .scan(&KeyRange::forward(start, end, 64), None, None)
    .await
    .expect("scan retired packs");
  for pair in pairs {
    let Ok(mut rec) = icode::decode::<WriteIntentRecord>(&pair.val) else {
      continue;
    };
    rec.created_ms = 0;
    let fence = kv.shard_fence(&pair.key).expect("fence retired intent");
    let item = WriteItem {
      key: pair.key,
      op: WriteOp::Put(icode::encode(&rec)),
      cond: WriteCond::None,
    };
    kv.write_batch(&[fence], &[item], None)
      .await
      .expect("expire retired intent");
  }
}
