//! `GV3_59` S3 create/delete bucket bounded KV contention retry regressions.

mod common;

use std::{cell::RefCell, collections::VecDeque, net::SocketAddr, rc::Rc};

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_s3_gateway::{DirectFileBody, DirectFileDuplicate, S3GatewayCfg, bind_s3_gateway};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::{DeadlineMs, EngineMask, Epoch, HlcTs};
use anydb_tenant::TenantPlane;
use common::{send_signed, setup_tenant_owner};
use hio::spawn_local;

/// Relational table id of `resource` control-plane rows.
const RESOURCE_ROW_TABLE_ID: u64 = 4;
/// Relational table id of `global_name` control-plane rows.
const GLOBAL_NAME_ROW_TABLE_ID: u64 = 252;

/// Extracts the relational table id from a physical KV row or index key.
fn key_table_id(key: &[u8]) -> Option<u64> {
  let table_bytes = match key.first()? {
    b's' => {
      let shard_len = usize::from(*key.get(1)?);
      key.get(2 + shard_len..10 + shard_len)?
    }
    b't' => key.get(1..9)?,
    _ => return None,
  };
  let raw: [u8; 8] = table_bytes.try_into().ok()?;
  Some(u64::from_be_bytes(raw))
}

/// Restricts transaction faults to bucket lifecycle rows so auth preflight stays unaffected.
fn is_bucket_lifecycle_txn_key(key: &[u8]) -> bool {
  matches!(
    key_table_id(key),
    Some(RESOURCE_ROW_TABLE_ID | GLOBAL_NAME_ROW_TABLE_ID)
  )
}

/// KV wrapper injecting transient `KvErr::KeyLocked` / `KvErr::LockTimeout` faults into
/// bucket lifecycle reads, transaction reads, key locks, and commits.
#[derive(Clone, Default)]
struct BucketRetryKv {
  inner: MemKvStore,
  get_fail_li: Rc<RefCell<VecDeque<KvErr>>>,
  txn_get_fail_li: Rc<RefCell<VecDeque<KvErr>>>,
  lock_fail_li: Rc<RefCell<VecDeque<KvErr>>>,
  commit_fail_li: Rc<RefCell<VecDeque<KvErr>>>,
}

impl BucketRetryKv {
  /// Injects one transient fault per covered KV hotspot.
  fn inject_contention(&self, err: &KvErr, with_lock: bool) {
    self.get_fail_li.borrow_mut().push_back(err.clone());
    self.txn_get_fail_li.borrow_mut().push_back(err.clone());
    self.commit_fail_li.borrow_mut().push_back(err.clone());
    if with_lock {
      self.lock_fail_li.borrow_mut().push_back(err.clone());
    }
  }

  /// Asserts every injected fault was consumed by a retried attempt.
  fn assert_drained(&self, ctx: &str) {
    assert!(
      self.get_fail_li.borrow().is_empty(),
      "{ctx}: injected get faults must be drained"
    );
    assert!(
      self.txn_get_fail_li.borrow().is_empty(),
      "{ctx}: injected txn get faults must be drained"
    );
    assert!(
      self.lock_fail_li.borrow().is_empty(),
      "{ctx}: injected lock faults must be drained"
    );
    assert!(
      self.commit_fail_li.borrow().is_empty(),
      "{ctx}: injected commit faults must be drained"
    );
  }
}

struct BucketRetryTxn {
  inner: MemKvTxn,
  parent: BucketRetryKv,
}

impl KvTxn for BucketRetryTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    if is_bucket_lifecycle_txn_key(key)
      && let Some(err) = self.parent.txn_get_fail_li.borrow_mut().pop_front()
    {
      return Err(err);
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
    if let Some(err) = self.parent.lock_fail_li.borrow_mut().pop_front() {
      return Err(err);
    }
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
    let next_err = self.parent.commit_fail_li.borrow_mut().pop_front();
    if let Some(err) = next_err {
      let _ = self.inner.rollback().await;
      return Err(err);
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for BucketRetryKv {
  type Txn = BucketRetryTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(BucketRetryTxn {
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
    if let Some(err) = self.get_fail_li.borrow_mut().pop_front() {
      return Err(err);
    }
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

impl CdcSource for BucketRetryKv {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

fn start_gateway<K, O>(kv: K, obj: O) -> (SocketAddr, String, Shutdown, hio::JoinHandle<()>)
where
  K: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  DirectFileDuplicate<O>: DirectFileBody,
{
  let stop = Shutdown::new();
  let addr: SocketAddr = "127.0.0.1:0".parse().expect("parse addr");
  let bound =
    bind_s3_gateway(addr, kv, obj, S3GatewayCfg::default(), stop.clone()).expect("bind gateway");
  let local = bound.local_addr().expect("local addr");
  let host = local.to_string();
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  (local, host, stop, srv)
}

async fn setup_tenant(kv: &BucketRetryKv) -> (String, Vec<u8>, TenantPlane<MemKvStore>) {
  let plane = TenantPlane::new(kv.inner.clone()).expect("tenant plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (_tid, _sess, ak, sk) =
    setup_tenant_owner(&plane, "gv3-59-retry", "gv3r59", b"sec-gv3-59").await;
  (ak, sk, plane)
}

#[hio::test]
async fn gv3_59_create_bucket_retries_transient_kv_contention() {
  let kv = BucketRetryKv::default();
  let obj = MemObjStore::new();
  let (ak, sk, _plane) = setup_tenant(&kv).await;
  let creds = (ak.as_str(), sk.as_slice());
  let (addr, host, stop, srv) = start_gateway(kv.clone(), obj);

  for (idx, err) in [KvErr::KeyLocked, KvErr::LockTimeout]
    .into_iter()
    .enumerate()
  {
    kv.inject_contention(&err, false);
    let bucket = format!("gv3-59-plain-{idx}");
    let resp = send_signed(addr, &host, "PUT", &format!("/{bucket}"), creds, &[], b"").await;
    assert_eq!(
      resp.status,
      200,
      "create bucket must retry {err}, body={}",
      resp.body_str()
    );
    kv.assert_drained("plain create bucket");

    // The retried bucket really exists, and a repeat create still reports a hard conflict.
    let again = send_signed(addr, &host, "PUT", &format!("/{bucket}"), creds, &[], b"").await;
    assert_eq!(
      again.status,
      409,
      "duplicate create must not be masked by retries, body={}",
      again.body_str()
    );
    kv.assert_drained("duplicate create bucket");
  }

  stop.trigger();
  srv.await.expect("srv shutdown");
}

#[hio::test]
async fn gv3_59_create_object_lock_bucket_retries_transient_kv_contention() {
  let kv = BucketRetryKv::default();
  let obj = MemObjStore::new();
  let (ak, sk, _plane) = setup_tenant(&kv).await;
  let creds = (ak.as_str(), sk.as_slice());
  let (addr, host, stop, srv) = start_gateway(kv.clone(), obj);

  for (idx, err) in [KvErr::KeyLocked, KvErr::LockTimeout]
    .into_iter()
    .enumerate()
  {
    kv.inject_contention(&err, true);
    let bucket = format!("gv3-59-lock-{idx}");
    let resp = send_signed(
      addr,
      &host,
      "PUT",
      &format!("/{bucket}"),
      creds,
      &[("x-amz-bucket-object-lock-enabled", "true")],
      b"",
    )
    .await;
    assert_eq!(
      resp.status,
      200,
      "object lock create must retry {err}, body={}",
      resp.body_str()
    );
    kv.assert_drained("object lock create bucket");
  }

  stop.trigger();
  srv.await.expect("srv shutdown");
}

#[hio::test]
async fn gv3_59_delete_bucket_retries_transient_kv_contention() {
  let kv = BucketRetryKv::default();
  let obj = MemObjStore::new();
  let (ak, sk, _plane) = setup_tenant(&kv).await;
  let creds = (ak.as_str(), sk.as_slice());
  let (addr, host, stop, srv) = start_gateway(kv.clone(), obj);

  for (idx, err) in [KvErr::KeyLocked, KvErr::LockTimeout]
    .into_iter()
    .enumerate()
  {
    let bucket = format!("gv3-59-del-{idx}");
    let created = send_signed(addr, &host, "PUT", &format!("/{bucket}"), creds, &[], b"").await;
    assert_eq!(
      created.status,
      200,
      "bucket setup must succeed, body={}",
      created.body_str()
    );
    kv.assert_drained("delete bucket setup");

    kv.inject_contention(&err, true);
    let deleted = send_signed(
      addr,
      &host,
      "DELETE",
      &format!("/{bucket}"),
      creds,
      &[],
      b"",
    )
    .await;
    assert_eq!(
      deleted.status,
      204,
      "delete bucket must retry {err}, body={}",
      deleted.body_str()
    );
    kv.assert_drained("delete bucket");
  }

  stop.trigger();
  srv.await.expect("srv shutdown");
}
