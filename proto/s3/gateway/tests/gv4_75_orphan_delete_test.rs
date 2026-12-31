//! `GV4_75` regression tests for shared sliding-window orphan blob reclamation and
//! jittered conflict backoff during retired-bucket cleanup.

mod common;

use core::{
  cell::{Cell, RefCell},
  future::Future,
};
use std::{collections::VecDeque, rc::Rc, time::Duration};

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::S3BucketAdapter;
use anydb_s3_gateway::{S3GatewayCfg, S3Store, bind_s3_gateway};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_tenant::EngineHub;
use anydb_spi_type::{DeadlineMs, EngineId, EngineMask, Epoch, HlcTs};
use anydb_tenant::TenantPlane;
use common::{send_signed, setup_tenant_owner};
use hio::{
  spawn_local,
  time::{sleep, timeout},
};

const LARGE_BLOB_LEN: usize = 32 * 1024;
const REFILL_THRESHOLD: usize = 8;

async fn setup_retired_bucket(
  name: &str,
  slug: &str,
  secret: &[u8],
  object_cnt: usize,
) -> (MemKvStore, MemObjStore, u64) {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (tid, session, ak, sk) = setup_tenant_owner(&plane, name, slug, secret).await;
  let stop = Shutdown::new();
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse().expect("addr"),
    kv.clone(),
    obj.clone(),
    S3GatewayCfg {
      max_skew_secs: None,
      cleanup_sweep_interval: None,
      ..S3GatewayCfg::default()
    },
    stop.clone(),
  )
  .expect("bind");
  let addr = bound.local_addr().expect("addr");
  let host = addr.to_string();
  let srv = spawn_local(async move { bound.serve().await });
  let creds = (ak.as_str(), sk.as_slice());

  assert_eq!(
    send_signed(addr, &host, "PUT", "/retire-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let payload = vec![b'P'; LARGE_BLOB_LEN];
  for idx in 0..object_cnt {
    let res = send_signed(
      addr,
      &host,
      "PUT",
      &format!("/retire-bkt/obj-{idx:03}.bin"),
      creds,
      &[],
      &payload,
    )
    .await;
    assert_eq!(res.status, 200);
  }
  let res = plane
    .resource_by_name(tid, "default", EngineId::S3.get(), "retire-bkt")
    .await
    .expect("lookup bucket")
    .expect("bucket exists");
  plane
    .retire_resource(
      &EngineHub::new(S3BucketAdapter),
      &session,
      res.resource_id,
      true,
    )
    .await
    .expect("retire bucket");
  stop.trigger();
  let _ = srv.await;
  (kv, obj, res.resource_id)
}

#[derive(Clone)]
struct BlockingDeleteObjStore {
  inner: MemObjStore,
  block_first: Rc<Cell<bool>>,
  other_deletes: Rc<Cell<usize>>,
}

impl BlockingDeleteObjStore {
  fn new(inner: MemObjStore) -> Self {
    Self {
      inner,
      block_first: Rc::new(Cell::new(true)),
      other_deletes: Rc::new(Cell::new(0)),
    }
  }
}

macro_rules! fwd_obj {
  ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
    $(async fn $name(&self, $($arg: $ty),*) -> $ret { self.inner.$name($($arg),*).await })*
  };
}

impl ObjStore for BlockingDeleteObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }
  fwd_obj! {
    get(key: &ObjKey) -> ObjResult<ObjData>;
    range_read(key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>>;
    head(key: &ObjKey) -> ObjResult<ObjMeta>;
    list_page(req: &ListPageReq) -> ObjResult<ListPage>;
    fence_epoch(scope: &str, epoch: Epoch) -> ObjResult<Epoch>;
  }
  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    let blocked = self.block_first.replace(false);
    if blocked {
      while self.other_deletes.get() < REFILL_THRESHOLD {
        sleep(Duration::from_millis(1)).await;
      }
    }
    let res = self.inner.delete(key, cond).await;
    if !blocked && res.is_ok() {
      self.other_deletes.set(self.other_deletes.get() + 1);
    }
    res
  }
}

impl ObjStreamStore for BlockingDeleteObjStore {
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
async fn gv4_75_sliding_window_refills_completed_orphan_delete_slot() {
  let (kv, inner_obj, bucket_id) = setup_retired_bucket(
    "gv475-slide",
    "gv475s",
    b"secret-gv475-sliding",
    REFILL_THRESHOLD + 4,
  )
  .await;
  let blobs = inner_obj
    .list_page(&ListPageReq::prefix("", 64))
    .await
    .expect("list blobs");
  assert_eq!(blobs.item_li.len(), REFILL_THRESHOLD + 4);
  let obj = BlockingDeleteObjStore::new(inner_obj.clone());
  let store = S3Store::new(kv, obj.clone()).expect("store");

  let swept = timeout(
    Duration::from_secs(2),
    store.sweep_pending_cleanups(Some(bucket_id)),
  )
  .await
  .expect("sliding window must refill while one delete is blocked")
  .expect("sweep ok");
  assert_eq!(swept, 1);
  assert!(obj.other_deletes.get() >= REFILL_THRESHOLD);
  let remaining = inner_obj
    .list_page(&ListPageReq::prefix("", 64))
    .await
    .expect("list remaining blobs");
  assert!(remaining.item_li.is_empty());
}

#[derive(Clone)]
struct ConflictKv {
  inner: MemKvStore,
  commit_fail_li: Rc<RefCell<VecDeque<KvErr>>>,
  commit_calls: Rc<Cell<usize>>,
}

impl ConflictKv {
  fn new(inner: MemKvStore) -> Self {
    Self {
      inner,
      commit_fail_li: Rc::new(RefCell::new(VecDeque::new())),
      commit_calls: Rc::new(Cell::new(0)),
    }
  }
}

struct ConflictKvTxn {
  inner: MemKvTxn,
  parent: ConflictKv,
}

impl KvTxn for ConflictKvTxn {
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
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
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
    self
      .parent
      .commit_calls
      .set(self.parent.commit_calls.get() + 1);
    let err = self.parent.commit_fail_li.borrow_mut().pop_front();
    if let Some(err) = err {
      let _ = self.inner.rollback().await;
      return Err(err);
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for ConflictKv {
  type Txn = ConflictKvTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(ConflictKvTxn {
      inner: self.inner.begin(deadline).await?,
      parent: self.clone(),
    })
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
    items: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, items, deadline).await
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
}

impl CdcSource for ConflictKv {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

#[hio::test]
async fn gv4_75_bucket_cleanup_conflict_retries_with_backoff() {
  let (kv, obj, bucket_id) =
    setup_retired_bucket("gv475-cfl", "gv475c", b"secret-gv475-conflict", 1).await;
  let kv = ConflictKv::new(kv);
  kv.commit_fail_li
    .borrow_mut()
    .extend([KvErr::Conflict, KvErr::Conflict]);
  let store = S3Store::new(kv.clone(), obj.clone()).expect("store");

  let swept = timeout(
    Duration::from_secs(5),
    store.sweep_pending_cleanups(Some(bucket_id)),
  )
  .await
  .expect("conflict retries must finish")
  .expect("sweep ok");
  assert_eq!(swept, 1);
  assert!(kv.commit_fail_li.borrow().is_empty());
  assert!(kv.commit_calls.get() >= 3);
  let remaining = obj
    .list_page(&ListPageReq::prefix("", 64))
    .await
    .expect("list remaining blobs");
  assert!(remaining.item_li.is_empty());
}
