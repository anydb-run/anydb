//! Fault-injection KV/ObjStore harness for `w3b_s3_pack_safety_test`.

use core::{
  cell::RefCell,
  error::Error,
  future::{Future, pending},
  mem,
};
use std::{net::SocketAddr, rc::Rc};

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_net::Shutdown;
use anydb_obj_s3::{
  PackCatalogRecord,
  key::{OBJ_PACK_CATALOG, OBJ_PREFIX, OBJ_WRITE_INTENT},
};
use anydb_s3_gateway::{S3GatewayCfg, bind_s3_gateway, meta::WriteIntentRecord};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
  WriteOp,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStorageStats,
  ObjStore, ObjStreamStore, PackSealResult, PackWriteItem, PackedNeedleRef, PutCond, RangeSpec,
  StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs};
use hio::{spawn_local, sync::Notify};

use crate::pack_store::PackMemObjStore;

pub(crate) async fn start_gw(
  kv: PackFaultKv,
  obj: PackFaultObjStore,
  pack_batch: Option<(usize, u64)>,
) -> Result<(SocketAddr, String, Shutdown, hio::JoinHandle<()>), Box<dyn Error>> {
  let stop = Shutdown::new();
  let cfg = S3GatewayCfg {
    max_skew_secs: None,
    cleanup_sweep_interval: None,
    ..Default::default()
  };
  let bound = bind_s3_gateway("127.0.0.1:0".parse()?, kv, obj, cfg, stop.clone())?;
  if let Some((target_bytes, coalesce_ms)) = pack_batch {
    bound.store().set_pack_batch_cfg(target_bytes, coalesce_ms);
  }
  let addr = bound.local_addr()?;
  let host = addr.to_string();
  let srv = spawn_local(async move {
    bound.serve().await.expect("serve");
  });
  Ok((addr, host, stop, srv))
}

#[derive(Clone, Default)]
pub(crate) struct PackFaultObjStore {
  pub(crate) inner: PackMemObjStore,
  pack_deltas: Rc<RefCell<Vec<(i64, i64)>>>,
  stats: Rc<RefCell<ObjStorageStats>>,
  pack_needles: Rc<RefCell<Vec<(String, u64, u64)>>>,
}

fn apply_signed(base: u64, delta: i64) -> u64 {
  if delta >= 0 {
    base.saturating_add(delta as u64)
  } else {
    base.saturating_sub(delta.unsigned_abs())
  }
}

impl PackFaultObjStore {
  pub(crate) fn stats(&self) -> ObjStorageStats {
    *self.stats.borrow()
  }

  pub(crate) fn take_pack_deltas(&self) -> Vec<(i64, i64)> {
    mem::take(&mut *self.pack_deltas.borrow_mut())
  }

  pub(crate) fn deletes(&self) -> u64 {
    self.inner.deletes.get()
  }
}

impl ObjStore for PackFaultObjStore {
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
        let mut st = self.stats.borrow_mut();
        st.pack_total_bytes = st.pack_total_bytes.saturating_sub(total);
        st.pack_live_bytes = st.pack_live_bytes.saturating_sub(live);
      }
    }
    Ok(removed)
  }

  async fn delete_empty_pack(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    let removed = self.inner.delete(key, cond).await?;
    if removed {
      let mut packs = self.pack_needles.borrow_mut();
      if let Some(pos) = packs.iter().position(|(k, ..)| k == key.as_str()) {
        let (_, total, _) = packs.swap_remove(pos);
        let mut st = self.stats.borrow_mut();
        st.pack_total_bytes = st.pack_total_bytes.saturating_sub(total);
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
    let mut st = self.stats.borrow_mut();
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
    self
      .pack_deltas
      .borrow_mut()
      .push((total_delta, live_delta));
    let mut st = self.stats.borrow_mut();
    st.pack_total_bytes = apply_signed(st.pack_total_bytes, total_delta);
    st.pack_live_bytes = apply_signed(st.pack_live_bytes, live_delta);
  }

  fn record_blob_ref_delta(&self, logical_delta: i64, unique_delta: i64) {
    let mut st = self.stats.borrow_mut();
    st.dedup_logical_bytes = apply_signed(st.dedup_logical_bytes, logical_delta);
    st.dedup_unique_bytes = apply_signed(st.dedup_unique_bytes, unique_delta);
  }

  fn storage_stats(&self) -> ObjStorageStats {
    *self.stats.borrow()
  }
}

impl ObjStreamStore for PackFaultObjStore {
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

#[derive(Clone)]
pub(crate) enum FaultKind {
  CatalogUndeterminedRollback,
  CatalogUndeterminedCommitted,
  PauseCatalogWrite(Rc<Notify>),
  CompactCommitUndeterminedRollback,
  IntentUndeterminedCommitted([u8; 16]),
}

#[derive(Clone, Default)]
pub(crate) struct PackFaultKv {
  pub(crate) inner: MemKvStore,
  armed: Rc<RefCell<Option<FaultKind>>>,
}

impl PackFaultKv {
  pub(crate) fn arm(&self, kind: FaultKind) {
    *self.armed.borrow_mut() = Some(kind);
  }
}

pub(crate) struct PackFaultTxn {
  inner: MemKvTxn,
  armed: Rc<RefCell<Option<FaultKind>>>,
  puts_catalog: bool,
  deletes_catalog: bool,
}

macro_rules! fwd_fault_kv {
  ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
    $(async fn $name(&self, $($arg: $ty),*) -> $ret { self.inner.$name($($arg),*).await })*
  };
}

impl KvStore for PackFaultKv {
  type Txn = PackFaultTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  fwd_fault_kv! {
    get(k: &[u8], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>>;
    get_versioned(k: &[u8], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Option<VersionedVal>>;
    batch_get(ks: &[&[u8]], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>>;
    scan(r: &KeyRange, ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Vec<KvPair>>;
    scan_into(r: &KeyRange, ts: Option<HlcTs>, out: &mut KvBatch, dl: Option<DeadlineMs>) -> KvResult<ScanStatus>;
    delete_range(f: &[ShardFence], s: &[u8], e: &[u8], dl: Option<DeadlineMs>) -> KvResult<u64>;
  }

  async fn write_batch(
    &self,
    f: &[ShardFence],
    items: &[WriteItem],
    dl: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    let puts_catalog = items.iter().any(|it| {
      it.key.starts_with(&[OBJ_PREFIX, OBJ_PACK_CATALOG]) && matches!(it.op, WriteOp::Put(_))
    });
    let deletes_catalog = items.iter().any(|it| {
      it.key.starts_with(&[OBJ_PREFIX, OBJ_PACK_CATALOG]) && matches!(it.op, WriteOp::Delete)
    });
    let matching_intent = |target_hash: [u8; 16]| -> bool {
      items.iter().any(|it| {
        if !it.key.starts_with(&[OBJ_PREFIX, OBJ_WRITE_INTENT]) {
          return false;
        }
        let WriteOp::Put(raw) = &it.op else {
          return false;
        };
        icode::decode::<WriteIntentRecord>(raw).is_ok_and(|rec| rec.coord.key_hash == target_hash)
      })
    };
    let fault = self.armed.borrow().clone();
    match fault {
      Some(FaultKind::CatalogUndeterminedRollback) if puts_catalog && !deletes_catalog => {
        *self.armed.borrow_mut() = None;
        return Err(KvErr::Undetermined);
      }
      Some(FaultKind::CatalogUndeterminedCommitted) if puts_catalog && !deletes_catalog => {
        *self.armed.borrow_mut() = None;
        self.inner.write_batch(f, items, dl).await?;
        return Err(KvErr::Undetermined);
      }
      Some(FaultKind::PauseCatalogWrite(ready)) if puts_catalog && !deletes_catalog => {
        *self.armed.borrow_mut() = None;
        ready.notify_one();
        pending::<()>().await;
        return Err(KvErr::Undetermined);
      }
      Some(FaultKind::IntentUndeterminedCommitted(target_hash)) if matching_intent(target_hash) => {
        *self.armed.borrow_mut() = None;
        self.inner.write_batch(f, items, dl).await?;
        return Err(KvErr::Undetermined);
      }
      _ => {}
    }
    self.inner.write_batch(f, items, dl).await
  }

  async fn begin(&self, dl: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(PackFaultTxn {
      inner: self.inner.begin(dl).await?,
      armed: Rc::clone(&self.armed),
      puts_catalog: false,
      deletes_catalog: false,
    })
  }
}

impl CdcSource for PackFaultKv {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    dl: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, dl).await
  }
}

impl KvTxn for PackFaultTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fwd_fault_kv! {
    get(k: &[u8], dl: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>>;
    batch_get(ks: &[&[u8]], dl: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>>;
    scan(r: &KeyRange, dl: Option<DeadlineMs>) -> KvResult<Vec<KvPair>>;
    scan_into(r: &KeyRange, out: &mut KvBatch, dl: Option<DeadlineMs>) -> KvResult<ScanStatus>;
  }

  async fn unlock_keys(&mut self, ks: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(ks).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    if key.starts_with(&[OBJ_PREFIX, OBJ_PACK_CATALOG]) {
      self.puts_catalog = true;
    }
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if key.starts_with(&[OBJ_PREFIX, OBJ_PACK_CATALOG]) {
      self.puts_catalog = true;
    }
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    if key.starts_with(&[OBJ_PREFIX, OBJ_PACK_CATALOG]) {
      self.deletes_catalog = true;
    }
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if key.starts_with(&[OBJ_PREFIX, OBJ_PACK_CATALOG]) {
      self.deletes_catalog = true;
    }
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, source: u64) {
    self.inner.set_txn_source(source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    dl: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, dl).await
  }

  async fn commit(self, fence_li: &[ShardFence], dl: Option<DeadlineMs>) -> KvResult<CommitRes> {
    let fault = self.armed.borrow().clone();
    if let Some(FaultKind::CompactCommitUndeterminedRollback) = fault
      && self.puts_catalog
      && self.deletes_catalog
    {
      *self.armed.borrow_mut() = None;
      self.inner.rollback().await?;
      return Err(KvErr::Undetermined);
    }
    self.inner.commit(fence_li, dl).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

pub(crate) fn pack_vol_key(pack_id: u64) -> ObjKey {
  ObjKey::parse(&format!("pack/{pack_id:016x}")).expect("pack obj key")
}

pub(crate) async fn scan_pack_catalogs(
  kv: &MemKvStore,
) -> Result<Vec<PackCatalogRecord>, Box<dyn Error>> {
  let pairs = kv
    .scan(
      &KeyRange::forward(
        vec![OBJ_PREFIX, OBJ_PACK_CATALOG],
        vec![OBJ_PREFIX, OBJ_PACK_CATALOG + 1],
        64,
      ),
      None,
      None,
    )
    .await?;
  pairs
    .into_iter()
    .map(|p| icode::decode(&p.val).map_err(Into::into))
    .collect()
}

pub(crate) async fn scan_write_intents(
  kv: &MemKvStore,
) -> Result<Vec<WriteIntentRecord>, Box<dyn Error>> {
  let pairs = kv
    .scan(
      &KeyRange::forward(
        vec![OBJ_PREFIX, OBJ_WRITE_INTENT],
        vec![OBJ_PREFIX, OBJ_WRITE_INTENT + 1],
        64,
      ),
      None,
      None,
    )
    .await?;
  pairs
    .into_iter()
    .map(|p| icode::decode(&p.val).map_err(Into::into))
    .collect()
}
