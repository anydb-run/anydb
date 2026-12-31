//! `GV1_20` tests: zero `inline_data` read amplification on `ListObjectsV2` and quota scans,
//! delimiter batch reuse, non-duplicated inline PUTs, single-scan CAS leases, and linear same-key batch delete.

mod common;

use core::cell::{Cell, RefCell};
use std::rc::Rc;

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::{
  ObjectVersionRecord,
  key::{object_version_key, quota_lease_key},
};
use anydb_s3_gateway::{
  KvQuotaLease, QuotaScopeKey, S3GatewayCfg, S3QuotaLeaseSpi, bind_s3_gateway,
  meta::{ObjectVersionMeta, version_meta_key},
};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, EngineId, EngineMask, Epoch, HlcTs};
use anydb_tenant::TenantPlane;
use common::{send_signed, setup_tenant_owner};
use hio::spawn_local;

#[derive(Clone, Default)]
struct ScanBytesKv {
  inner: MemKvStore,
  scan_calls: Rc<Cell<u64>>,
  txn_scan_calls: Rc<Cell<u64>>,
  max_scan_val_len: Rc<Cell<usize>>,
  fail_next_lease_cas: Rc<Cell<usize>>,
  fail_lease_key: Rc<RefCell<Option<Vec<u8>>>>,
}

impl ScanBytesKv {
  fn reset_metrics(&self) {
    self.scan_calls.set(0);
    self.txn_scan_calls.set(0);
    self.max_scan_val_len.set(0);
  }

  fn record_pairs(&self, pairs: &[KvPair]) {
    let mut max_v = self.max_scan_val_len.get();
    for pair in pairs {
      max_v = max_v.max(pair.val.len());
    }
    self.max_scan_val_len.set(max_v);
  }
}

struct ScanBytesTxn {
  inner: MemKvTxn,
  parent: ScanBytesKv,
}

impl KvTxn for ScanBytesTxn {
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
    self
      .parent
      .txn_scan_calls
      .set(self.parent.txn_scan_calls.get() + 1);
    let pairs = self.inner.scan(range, deadline).await?;
    self.parent.record_pairs(&pairs);
    Ok(pairs)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self
      .parent
      .txn_scan_calls
      .set(self.parent.txn_scan_calls.get() + 1);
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
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for ScanBytesKv {
  type Txn = ScanBytesTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(ScanBytesTxn {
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
    self.scan_calls.set(self.scan_calls.get() + 1);
    let pairs = self.inner.scan(range, read_ts, deadline).await?;
    self.record_pairs(&pairs);
    Ok(pairs)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.scan_calls.set(self.scan_calls.get() + 1);
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    items: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    if self.fail_next_lease_cas.get() > 0
      && self
        .fail_lease_key
        .borrow()
        .as_ref()
        .is_some_and(|k| items.iter().any(|it| &it.key == k))
    {
      self
        .fail_next_lease_cas
        .set(self.fail_next_lease_cas.get() - 1);
      return Err(KvErr::VersionMismatch);
    }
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

impl CdcSource for ScanBytesKv {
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
async fn gv1_20_zero_inline_list_amp_single_inline_put_and_linear_batch_delete() {
  let kv = ScanBytesKv::default();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.inner.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (tid, _session, ak, sk) =
    setup_tenant_owner(&plane, "gv120", "gv120", b"secret-gv120-amp-test").await;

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

  assert_eq!(
    send_signed((addr, &host), "PUT", "/amp-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let res = plane
    .resource_by_name(tid, "default", EngineId::S3.get(), "amp-bkt")
    .await
    .expect("res")
    .expect("bucket");
  let bid = res.resource_id;

  // Enable versioning and store 32 inline 8 KiB objects spanning delimiter subdirs + flat files.
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/amp-bkt?versioning",
      creds,
      &[],
      b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>",
    )
    .await
    .status,
    200
  );
  let inline_8k = vec![0x6a_u8; 8 * 1024];
  let mut vid_map = Vec::new();
  for i in 0..16_u32 {
    let r1 = send_signed(
      (addr, &host),
      "PUT",
      &format!("/amp-bkt/d{i:02}/item.bin"),
      creds,
      &[],
      &inline_8k,
    )
    .await;
    assert_eq!(r1.status, 200);
    let r2 = send_signed(
      (addr, &host),
      "PUT",
      &format!("/amp-bkt/f{i:02}.bin"),
      creds,
      &[],
      &inline_8k,
    )
    .await;
    assert_eq!(r2.status, 200);
    vid_map.push(r2.header("x-amz-version-id").expect("vid").to_owned());
  }

  // Verify ObjectVersionRecord does not duplicate 8 KiB inline_data while current.
  let vm_raw = kv
    .get(&version_meta_key(bid, "f00.bin", &vid_map[0]), None, None)
    .await
    .expect("kv")
    .expect("vm");
  let vm: ObjectVersionMeta = icode::decode(&vm_raw).expect("decode vm");
  let ver_raw = kv
    .get(
      &object_version_key(bid, "f00.bin", vm.hlc_ms, vm.hlc_logical, vm.seq),
      None,
      None,
    )
    .await
    .expect("kv")
    .expect("ver");
  let ver: ObjectVersionRecord = icode::decode(&ver_raw).expect("decode ver");
  assert!(
    ver.inline_data.is_empty(),
    "current ObjectVersionRecord must not double-store inline_data"
  );
  // Yet explicit ?versionId read returns the full 8 KiB payload transparently.
  let get_vid = send_signed(
    (addr, &host),
    "GET",
    &format!("/amp-bkt/f00.bin?versionId={}", vid_map[0]),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!((get_vid.status, get_vid.body), (200, inline_8k.clone()));

  // ListObjectsV2 with delimiter="/" reads zero 8 KiB payloads and reuses scanned batch rows.
  kv.reset_metrics();
  let list = send_signed(
    (addr, &host),
    "GET",
    "/amp-bkt?list-type=2&delimiter=/&max-keys=100",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(list.status, 200);
  assert_eq!(list.body_str().matches("<CommonPrefixes>").count(), 16);
  assert_eq!(list.body_str().matches("<Contents>").count(), 16);
  assert!(
    kv.max_scan_val_len.get() <= 128,
    "ListObjectsV2 scanned inline payload bytes: max_val={}",
    kv.max_scan_val_len.get()
  );

  // Batch delete 200 versions of the same key executes in O(K) linear scan count without scanning inline_data.
  let mut same_vids = Vec::with_capacity(200);
  for seq in 0..200_u32 {
    let body = format!("v-{seq:03}-{}", "x".repeat(4096));
    let put = send_signed(
      (addr, &host),
      "PUT",
      "/amp-bkt/same.txt",
      creds,
      &[],
      body.as_bytes(),
    )
    .await;
    assert_eq!(put.status, 200);
    same_vids.push(put.header("x-amz-version-id").expect("vid").to_owned());
  }
  let mut del_xml = String::from("<Delete><Quiet>true</Quiet>");
  for vid in &same_vids {
    del_xml.push_str(&format!(
      "<Object><Key>same.txt</Key><VersionId>{vid}</VersionId></Object>"
    ));
  }
  del_xml.push_str("</Delete>");
  kv.reset_metrics();
  let del_resp = send_signed(
    (addr, &host),
    "POST",
    "/amp-bkt?delete",
    creds,
    &[],
    del_xml.as_bytes(),
  )
  .await;
  assert_eq!(del_resp.status, 200);
  assert!(
    kv.txn_scan_calls.get() <= 16,
    "200 same-key deletes degraded into quadratic scans: {}",
    kv.txn_scan_calls.get()
  );
  assert!(
    kv.max_scan_val_len.get() <= 128,
    "same-key version deletion scanned inline payload bytes: {}",
    kv.max_scan_val_len.get()
  );

  // Quota lease acquire_lease under 3x CAS failure scans the bucket at most once and zero inline_data.
  let quota_xml = b"<QuotaConfiguration><MaxLogicalBytes>104857600</MaxLogicalBytes><MaxObjectCount>1000</MaxObjectCount></QuotaConfiguration>";
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/amp-bkt?quota",
      creds,
      &[],
      quota_xml
    )
    .await
    .status,
    200
  );
  let lease = KvQuotaLease::new(kv.clone());
  kv.reset_metrics();
  *kv.fail_lease_key.borrow_mut() = Some(quota_lease_key(bid, res.incarnation));
  kv.fail_next_lease_cas.set(3);
  let grant = lease
    .acquire_lease(
      QuotaScopeKey {
        tenant_id: tid,
        bucket_id: bid,
        incarnation: res.incarnation,
      },
      1024,
      1,
      1_700_000_000_000,
    )
    .await
    .expect("lease acquire");
  assert!(grant.is_some());
  assert_eq!(
    kv.txn_scan_calls.get(),
    1,
    "acquire_lease must scan bucket usage once across CAS retries"
  );
  assert!(
    kv.max_scan_val_len.get() <= 128,
    "quota usage scan pulled inline_data bytes: {}",
    kv.max_scan_val_len.get()
  );

  stop.trigger();
  let _ = srv.await;
}
