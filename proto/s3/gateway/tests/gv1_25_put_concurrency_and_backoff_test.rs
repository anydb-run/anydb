//! Concurrent PUT regression tests covering per-core epoch allocation,
//! `TenantError::Kv`/`Rel` mapping, `KeyLocked`/`LockTimeout` retries,
//! batched metadata reads, and outer request timeout enforcement.

mod common;

use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
use std::{collections::VecDeque, rc::Rc};

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::{
  ObjectCurrentRecord,
  key::{OBJ_EXTRA_META, OBJ_OBJECT_CURRENT, OBJ_PREFIX, OBJ_VERSION_LIST, object_current_key},
};
use anydb_s3_gateway::{S3ErrCode, S3Error, S3GatewayCfg, bind_s3_gateway};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::RelErr;
use anydb_spi_type::{DeadlineMs, EngineId, EngineMask, Epoch, HlcTs};
use anydb_tenant::{AllocCategory, Error as TenantError, TenantPlane};
use common::{send_signed, setup_tenant_owner};
use hio::{spawn_local, time::sleep};
use ihash::{HashSet, HashSetExt};

#[derive(Clone, Default)]
struct ContentionKv {
  inner: MemKvStore,
  blob_alloc_kv_hits: Rc<Cell<u64>>,
  upload_alloc_kv_hits: Rc<Cell<u64>>,
  max_kv_batch_get_len: Rc<Cell<usize>>,
  max_txn_batch_get_len: Rc<Cell<usize>>,
  blob_alloc_fail_li: Rc<RefCell<VecDeque<KvErr>>>,
  obj_commit_fail_li: Rc<RefCell<VecDeque<KvErr>>>,
  meta_commit_fail_li: Rc<RefCell<VecDeque<KvErr>>>,
  stall_kv_gets_ms: Rc<Cell<u64>>,
}

const SYS_AUTOID_TABLE: u64 = 133;
const AUTOID_KIND_GLOBAL_SEQ: u8 = 22;

fn is_global_seq_key(key: &[u8], cat: AllocCategory) -> bool {
  if key.len() != 43 || key[0] != b't' || key[9] != b'r' {
    return false;
  }
  let (Ok(table_b), Ok(org_b), Ok(db_b), Ok(obj_b), Ok(sub_b)) = (
    key[1..9].try_into(),
    key[10..18].try_into(),
    key[18..26].try_into(),
    key[27..35].try_into(),
    key[35..43].try_into(),
  ) else {
    return false;
  };
  let table_id = u64::from_be_bytes(table_b);
  let org_id = u64::from_be_bytes(org_b);
  let db_id = u64::from_be_bytes(db_b);
  let kind = key[26];
  let obj_id = u64::from_be_bytes(obj_b);
  let sub_id = u64::from_be_bytes(sub_b);
  table_id == SYS_AUTOID_TABLE
    && org_id == 0
    && db_id == 0
    && kind == AUTOID_KIND_GLOBAL_SEQ
    && obj_id == u64::from(cat.code())
    && sub_id == 0
}

impl ContentionKv {
  fn note_key_touch(&self, key: &[u8]) {
    if is_global_seq_key(key, AllocCategory::S3Blob) {
      self
        .blob_alloc_kv_hits
        .set(self.blob_alloc_kv_hits.get() + 1);
    } else if is_global_seq_key(key, AllocCategory::S3Upload) {
      self
        .upload_alloc_kv_hits
        .set(self.upload_alloc_kv_hits.get() + 1);
    }
  }
}

struct ContentionTxn {
  inner: MemKvTxn,
  parent: ContentionKv,
  wrote_blob_alloc: bool,
  wrote_upload_alloc: bool,
  wrote_obj_cur: bool,
  wrote_cur_via_put: bool,
  wrote_ver_list: bool,
  wrote_extra_meta: bool,
}

impl ContentionTxn {
  fn track_key(&mut self, key: &[u8]) {
    self.parent.note_key_touch(key);
    if is_global_seq_key(key, AllocCategory::S3Blob) {
      self.wrote_blob_alloc = true;
    } else if is_global_seq_key(key, AllocCategory::S3Upload) {
      self.wrote_upload_alloc = true;
    }
    if key.starts_with(&[OBJ_PREFIX, OBJ_OBJECT_CURRENT]) {
      self.wrote_obj_cur = true;
    } else if key.starts_with(&[OBJ_PREFIX, OBJ_VERSION_LIST]) {
      self.wrote_ver_list = true;
    } else if key.starts_with(&[OBJ_PREFIX, OBJ_EXTRA_META]) {
      self.wrote_extra_meta = true;
    }
  }
}

impl KvTxn for ContentionTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.parent.note_key_touch(key);
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self
      .parent
      .max_txn_batch_get_len
      .set(self.parent.max_txn_batch_get_len.get().max(key_li.len()));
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
    if key.starts_with(&[OBJ_PREFIX, OBJ_OBJECT_CURRENT]) {
      self.wrote_cur_via_put = true;
    }
    self.track_key(&key);
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.track_key(&key);
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.track_key(&key);
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.track_key(&key);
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
    for k in key_li {
      self.parent.note_key_touch(k);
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
    if self.wrote_blob_alloc {
      let err = self.parent.blob_alloc_fail_li.borrow_mut().pop_front();
      if let Some(err) = err {
        let _ = self.inner.rollback().await;
        return Err(err);
      }
    }
    if self.wrote_obj_cur {
      let err = self.parent.obj_commit_fail_li.borrow_mut().pop_front();
      if let Some(err) = err {
        let _ = self.inner.rollback().await;
        return Err(err);
      }
    }
    if (self.wrote_cur_via_put && !self.wrote_ver_list)
      || (!self.wrote_obj_cur && self.wrote_extra_meta)
    {
      let err = self.parent.meta_commit_fail_li.borrow_mut().pop_front();
      if let Some(err) = err {
        let _ = self.inner.rollback().await;
        return Err(err);
      }
    }
    let _ = self.wrote_upload_alloc;
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for ContentionKv {
  type Txn = ContentionTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(ContentionTxn {
      inner: self.inner.begin(deadline).await?,
      parent: self.clone(),
      wrote_blob_alloc: false,
      wrote_upload_alloc: false,
      wrote_obj_cur: false,
      wrote_cur_via_put: false,
      wrote_ver_list: false,
      wrote_extra_meta: false,
    })
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    let stall = self.stall_kv_gets_ms.get();
    if stall > 0 {
      sleep(Duration::from_millis(stall)).await;
    }
    self.note_key_touch(key);
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.note_key_touch(key);
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    let stall = self.stall_kv_gets_ms.get();
    if stall > 0 {
      sleep(Duration::from_millis(stall)).await;
    }
    self
      .max_kv_batch_get_len
      .set(self.max_kv_batch_get_len.get().max(key_li.len()));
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

impl CdcSource for ContentionKv {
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
async fn gv1_25_error_mapping_and_concurrent_epoch_alloc_with_lock_retries() {
  // 1. TenantError::Kv and TenantError::Rel must delegate KeyLocked/LockTimeout -> ServiceUnavailable (503).
  assert_eq!(
    S3Error::from(TenantError::Kv(KvErr::KeyLocked)).code(),
    S3ErrCode::ServiceUnavailable
  );
  assert_eq!(
    S3Error::from(TenantError::Kv(KvErr::LockTimeout)).code(),
    S3ErrCode::ServiceUnavailable
  );
  assert_eq!(
    S3Error::from(TenantError::Rel(RelErr::Kv(Box::new(KvErr::LockTimeout)))).code(),
    S3ErrCode::ServiceUnavailable
  );

  let kv = ContentionKv::default();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.inner.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (tid, _session, ak, sk) =
    setup_tenant_owner(&plane, "gv125", "gv125", b"secret-gv125-concurrency").await;
  let stop = Shutdown::new();
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse().expect("addr"),
    kv.clone(),
    obj,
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
  let creds = (ak.as_str(), sk.as_slice());
  let srv = spawn_local(async move { bound.serve().await });

  for bkt in ["c-bkt-0", "c-bkt-1"] {
    assert_eq!(
      send_signed((addr, &host), "PUT", &format!("/{bkt}"), creds, &[], b"")
        .await
        .status,
      200
    );
  }

  // Inject initial KeyLocked contention on GlobalAllocRow and object publication commits.
  kv.blob_alloc_fail_li
    .borrow_mut()
    .extend([KvErr::KeyLocked, KvErr::LockTimeout]);
  kv.obj_commit_fail_li.borrow_mut().extend([
    KvErr::KeyLocked,
    KvErr::LockTimeout,
    KvErr::Conflict,
  ]);

  // 2. Concurrent Pack (20 KiB), Direct (300 KiB), and Multipart Upload creation.
  let pack_body = vec![0x5a_u8; 20 * 1024];
  let direct_body = vec![0x7c_u8; 300 * 1024];
  let mut tasks = Vec::new();
  for i in 0..10_usize {
    let bkt = if i % 2 == 0 { "c-bkt-0" } else { "c-bkt-1" };
    let path = format!("/{bkt}/pack-{i}.bin");
    let h = host.clone();
    let a = ak.clone();
    let s = sk.clone();
    let payload = pack_body.clone();
    tasks.push(spawn_local(async move {
      let c = (a.as_str(), s.as_slice());
      send_signed((addr, &h), "PUT", &path, c, &[], &payload)
        .await
        .status
    }));
  }
  for i in 0..2_usize {
    let path = format!("/c-bkt-0/direct-{i}.bin");
    let h = host.clone();
    let a = ak.clone();
    let s = sk.clone();
    let payload = direct_body.clone();
    tasks.push(spawn_local(async move {
      let c = (a.as_str(), s.as_slice());
      send_signed((addr, &h), "PUT", &path, c, &[], &payload)
        .await
        .status
    }));
  }
  for i in 0..4_usize {
    let path = format!("/c-bkt-1/mp-{i}.bin?uploads");
    let h = host.clone();
    let a = ak.clone();
    let s = sk.clone();
    tasks.push(spawn_local(async move {
      let c = (a.as_str(), s.as_slice());
      send_signed((addr, &h), "POST", &path, c, &[], b"")
        .await
        .status
    }));
  }
  for t in tasks {
    assert_eq!(t.await.expect("task"), 200);
  }
  assert!(kv.blob_alloc_fail_li.borrow().is_empty());
  assert!(kv.obj_commit_fail_li.borrow().is_empty());

  // 3. Steady-state PUTs and CreateMultipartUploads must touch GlobalAllocRow zero times.
  kv.blob_alloc_kv_hits.set(0);
  kv.upload_alloc_kv_hits.set(0);
  for i in 10..18_usize {
    let path = format!("/c-bkt-0/steady-{i}.bin");
    assert_eq!(
      send_signed((addr, &host), "PUT", &path, creds, &[], &pack_body)
        .await
        .status,
      200
    );
  }
  for i in 4..8_usize {
    let path = format!("/c-bkt-1/mp-steady-{i}.bin?uploads");
    assert_eq!(
      send_signed((addr, &host), "POST", &path, creds, &[], b"")
        .await
        .status,
      200
    );
  }
  assert_eq!(
    kv.blob_alloc_kv_hits.get(),
    0,
    "steady-state PUTs must not touch GlobalAllocRow(s3_blob)"
  );
  assert_eq!(
    kv.upload_alloc_kv_hits.get(),
    0,
    "steady-state multipart inits must not touch GlobalAllocRow(s3_upload)"
  );

  // 4. Verify batched config/current reads and high-bit uniqueness of allocated blob_ids.
  assert!(kv.max_kv_batch_get_len.get() >= 3);
  assert!(kv.max_txn_batch_get_len.get() >= 2);
  let res0 = plane
    .resource_by_name(tid, "default", EngineId::S3.get(), "c-bkt-0")
    .await
    .expect("res0")
    .expect("bkt0");
  let mut seen_blob_ids = HashSet::new();
  for i in 0..18_usize {
    let key = if i < 10 && i % 2 == 1 {
      continue;
    } else if i < 10 {
      format!("pack-{i}.bin")
    } else {
      format!("steady-{i}.bin")
    };
    let raw = kv
      .inner
      .get(&object_current_key(res0.resource_id, &key), None, None)
      .await
      .expect("get cur")
      .expect("cur row");
    let cur: ObjectCurrentRecord = icode::decode(&raw).expect("decode cur");
    let bref = cur.blob_ref.expect("blob_ref");
    assert_eq!(bref.blob_id >> 63, 1, "epoch id must set bit 63");
    assert!(seen_blob_ids.insert(bref.blob_id), "duplicate blob_id");
  }

  // 5. Object metadata update (?tagging) must retry on KeyLocked/LockTimeout.
  kv.meta_commit_fail_li
    .borrow_mut()
    .extend([KvErr::KeyLocked, KvErr::LockTimeout]);
  let tag_xml = b"<Tagging><TagSet><Tag><Key>k</Key><Value>v</Value></Tag></TagSet></Tagging>";
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/c-bkt-0/pack-0.bin?tagging",
      creds,
      &[],
      tag_xml
    )
    .await
    .status,
    200
  );
  assert!(kv.meta_commit_fail_li.borrow().is_empty());

  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn gv1_25_request_timeout_guards_stalled_dispatch() {
  let kv = ContentionKv::default();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.inner.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (_tid, _session, ak, sk) =
    setup_tenant_owner(&plane, "gv125to", "gv125to", b"secret-gv125-timeout").await;
  let stop = Shutdown::new();
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse().expect("addr"),
    kv.clone(),
    obj,
    S3GatewayCfg {
      max_skew_secs: None,
      cleanup_sweep_interval: None,
      request_timeout: Some(Duration::from_millis(40)),
      ..S3GatewayCfg::default()
    },
    stop.clone(),
  )
  .expect("bind");
  let addr = bound.local_addr().expect("addr");
  let host = addr.to_string();
  let creds = (ak.as_str(), sk.as_slice());
  let srv = spawn_local(async move { bound.serve().await });

  assert_eq!(
    send_signed((addr, &host), "PUT", "/to-bkt", creds, &[], b"")
      .await
      .status,
    200
  );

  kv.stall_kv_gets_ms.set(220);
  let resp = send_signed((addr, &host), "GET", "/to-bkt/missing", creds, &[], b"").await;
  kv.stall_kv_gets_ms.set(0);
  assert_eq!(resp.status, 408);
  assert!(resp.body_str().contains("<Code>RequestTimeout</Code>"));

  stop.trigger();
  let _ = srv.await;
}
