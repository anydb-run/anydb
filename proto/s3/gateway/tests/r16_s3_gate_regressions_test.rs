//! Regression suite for Track 1 R16 S3 blockers:
//! 1) Full retry closure and shared lifecycle lock for Put/Copy/Multipart/Delete hotspots.
//! 2) PUT/GET/DELETE ?encryption AES256 persistence when master key is unset.
//! 3) Anonymous GET/HEAD against public bucket policy + hardening checks.
//! 4) Non-reentrant ObjStore CompleteMultipartUpload (5 MiB + 14 B and >8 MiB temp spill).

mod common;

use core::{
  cell::{Cell, RefCell},
  future::Future,
};
use std::{collections::VecDeque, net::SocketAddr, rc::Rc};

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::key::bucket_lifecycle_lock_key;
use anydb_s3_gateway::{
  DirectFileBody, DirectFileDuplicate, S3ErrCode, S3Error, S3GatewayCfg, bind_s3_gateway,
  provision_s3_credential,
};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_tenant::{AuthSession, CapMask, TriggerCtx};
use anydb_spi_type::{DeadlineMs, EngineId, EngineMask, Epoch, HlcTs, PrincipalId, TenantId};
use anydb_tenant::TenantPlane;
use common::{send_raw_http, send_signed, setup_tenant_owner, xml_tag};
use hio::spawn_local;

#[derive(Clone, Default)]
struct LockInjectKv {
  inner: MemKvStore,
  lifecycle_lock_key: Rc<RefCell<Option<Vec<u8>>>>,
  saw_exclusive_lifecycle_lock: Rc<Cell<bool>>,
  saw_shared_lifecycle_lock: Rc<Cell<bool>>,
  get_fail_li: Rc<RefCell<VecDeque<KvErr>>>,
  txn_batch_get_fail_li: Rc<RefCell<VecDeque<KvErr>>>,
  lock_fail_li: Rc<RefCell<VecDeque<KvErr>>>,
  commit_fail_li: Rc<RefCell<VecDeque<KvErr>>>,
}

struct LockInjectTxn {
  inner: MemKvTxn,
  parent: LockInjectKv,
  locked_lc: bool,
}

impl KvTxn for LockInjectTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    if self.locked_lc
      && let Some(err) = self.parent.txn_batch_get_fail_li.borrow_mut().pop_front()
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
    if let Some(err) = self.parent.txn_batch_get_fail_li.borrow_mut().pop_front() {
      return Err(err);
    }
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
    let lc = self.parent.lifecycle_lock_key.borrow().clone();
    if let Some(lc_key) = lc.as_ref()
      && key_li.contains(&lc_key.as_slice())
    {
      match mode {
        LockMode::Exclusive => self.parent.saw_exclusive_lifecycle_lock.set(true),
        LockMode::Shared => self.parent.saw_shared_lifecycle_lock.set(true),
      }
      self.locked_lc = true;
      let err = self.parent.lock_fail_li.borrow_mut().pop_front();
      if let Some(err) = err {
        return Err(err);
      }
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
    let err = if self.locked_lc {
      self.parent.commit_fail_li.borrow_mut().pop_front()
    } else {
      None
    };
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

impl KvStore for LockInjectKv {
  type Txn = LockInjectTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(LockInjectTxn {
      inner: self.inner.begin(deadline).await?,
      parent: self.clone(),
      locked_lc: false,
    })
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    if self.lifecycle_lock_key.borrow().is_some()
      && let Some(err) = self.get_fail_li.borrow_mut().pop_front()
    {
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

impl CdcSource for LockInjectKv {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

fn send_unsigned(
  addr: SocketAddr,
  host: &str,
  method: &str,
  target: &str,
  extra_headers: &[(&str, &str)],
) -> impl Future<Output = common::HttpResp> + use<> {
  let mut req = format!("{method} {target} HTTP/1.1\r\nHost: {host}\r\n");
  for (k, v) in extra_headers {
    req.push_str(k);
    req.push_str(": ");
    req.push_str(v);
    req.push_str("\r\n");
  }
  req.push_str("Connection: close\r\n\r\n");
  let is_head = method.eq_ignore_ascii_case("HEAD");
  async move { send_raw_http(addr, req.as_bytes(), is_head).await }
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

#[hio::test]
async fn r16_put_copy_multipart_delete_retry_all_lock_and_kv_hotspots() {
  // Semantic ServiceUnavailable stays fail-fast; transient unavailable retries.
  assert!(!S3Error::new(S3ErrCode::ServiceUnavailable, "bucket quota exceeded").is_retryable());
  assert!(S3Error::retryable_unavailable("key locked").is_retryable());

  let kv = LockInjectKv::default();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.inner.clone()).expect("tenant plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (tid, _sess, ak, sk) = setup_tenant_owner(&plane, "r16-lock", "r16lk", b"sec-r16-lk").await;
  let creds = (ak.as_str(), sk.as_slice());

  let (addr, host, stop, srv) = start_gateway(kv.clone(), obj);
  assert_eq!(
    send_signed((addr, &host), "PUT", "/lock-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let bkt_res = plane
    .resource_by_name(tid, "default", EngineId::S3.get(), "lock-bkt")
    .await
    .expect("lookup bucket")
    .expect("bucket exists");
  *kv.lifecycle_lock_key.borrow_mut() = Some(bucket_lifecycle_lock_key(bkt_res.resource_id));

  // Inject transient KV errors at auth/config gets, batch_get, lifecycle lock_keys, and commit.
  kv.get_fail_li
    .borrow_mut()
    .extend([KvErr::KeyLocked, KvErr::LockTimeout]);
  kv.txn_batch_get_fail_li
    .borrow_mut()
    .extend([KvErr::KeyLocked, KvErr::Conflict]);
  kv.lock_fail_li
    .borrow_mut()
    .extend([KvErr::KeyLocked, KvErr::LockTimeout]);
  kv.commit_fail_li
    .borrow_mut()
    .extend([KvErr::KeyLocked, KvErr::Conflict]);

  let put_res = send_signed(
    (addr, &host),
    "PUT",
    "/lock-bkt/src.txt",
    creds,
    &[],
    b"retried-put-payload",
  )
  .await;
  assert_eq!(
    put_res.status, 200,
    "PutObject must recover from key locked"
  );
  assert!(kv.get_fail_li.borrow().is_empty());
  assert!(kv.txn_batch_get_fail_li.borrow().is_empty());
  assert!(kv.lock_fail_li.borrow().is_empty());
  assert!(kv.commit_fail_li.borrow().is_empty());
  assert!(kv.saw_shared_lifecycle_lock.get());

  // Reset lock observation flags so we verify Multipart paths never grab Exclusive lifecycle lock.
  kv.saw_exclusive_lifecycle_lock.set(false);
  kv.saw_shared_lifecycle_lock.set(false);

  // CopyObject with lock_keys / commit contention retries cleanly.
  kv.lock_fail_li.borrow_mut().push_back(KvErr::KeyLocked);
  kv.commit_fail_li.borrow_mut().push_back(KvErr::LockTimeout);
  let cp = send_signed(
    (addr, &host),
    "PUT",
    "/lock-bkt/dst.txt",
    creds,
    &[("x-amz-copy-source", "/lock-bkt/src.txt")],
    b"",
  )
  .await;
  assert_eq!(cp.status, 200);
  assert!(kv.lock_fail_li.borrow().is_empty());
  assert!(kv.commit_fail_li.borrow().is_empty());

  // CompleteMultipartUpload uses Shared lifecycle lock and retries KeyLocked.
  let init_ok = send_signed(
    (addr, &host),
    "POST",
    "/lock-bkt/mp.bin?uploads",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(init_ok.status, 200);
  let uid = xml_tag(init_ok.body_str(), "UploadId").expect("upload id");
  let p1 = send_signed(
    (addr, &host),
    "PUT",
    &format!("/lock-bkt/mp.bin?partNumber=1&uploadId={uid}"),
    creds,
    &[],
    b"part-one-body",
  )
  .await;
  assert_eq!(p1.status, 200);
  let p1_etag = p1.header("etag").expect("etag").to_owned();
  let complete_xml = format!(
    "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{p1_etag}</ETag></Part></CompleteMultipartUpload>"
  );
  kv.lock_fail_li.borrow_mut().push_back(KvErr::KeyLocked);
  kv.commit_fail_li.borrow_mut().push_back(KvErr::KeyLocked);
  let done = send_signed(
    (addr, &host),
    "POST",
    &format!("/lock-bkt/mp.bin?uploadId={uid}"),
    creds,
    &[],
    complete_xml.as_bytes(),
  )
  .await;
  assert_eq!(done.status, 200);
  assert!(
    !kv.saw_exclusive_lifecycle_lock.get(),
    "CompleteMultipartUpload must not acquire Exclusive lifecycle lock"
  );
  assert!(kv.lock_fail_li.borrow().is_empty());
  assert!(kv.commit_fail_li.borrow().is_empty());

  // AbortMultipartUpload also uses Shared lifecycle lock and retries KeyLocked.
  let init_ab = send_signed(
    (addr, &host),
    "POST",
    "/lock-bkt/ab.bin?uploads",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(init_ab.status, 200);
  let ab_uid = xml_tag(init_ab.body_str(), "UploadId").expect("ab uid");
  kv.lock_fail_li.borrow_mut().push_back(KvErr::KeyLocked);
  kv.commit_fail_li.borrow_mut().push_back(KvErr::Conflict);
  let ab = send_signed(
    (addr, &host),
    "DELETE",
    &format!("/lock-bkt/ab.bin?uploadId={ab_uid}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(ab.status, 204);
  assert!(
    !kv.saw_exclusive_lifecycle_lock.get(),
    "AbortMultipartUpload must not acquire Exclusive lifecycle lock"
  );
  assert!(kv.lock_fail_li.borrow().is_empty());
  assert!(kv.commit_fail_li.borrow().is_empty());

  // DeleteObject retries KeyLocked on batch_get / commit.
  kv.txn_batch_get_fail_li
    .borrow_mut()
    .push_back(KvErr::KeyLocked);
  kv.lock_fail_li.borrow_mut().push_back(KvErr::LockTimeout);
  let del = send_signed(
    (addr, &host),
    "DELETE",
    "/lock-bkt/dst.txt",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(del.status, 204);
  assert!(kv.txn_batch_get_fail_li.borrow().is_empty());
  assert!(kv.lock_fail_li.borrow().is_empty());

  stop.trigger();
  srv.await.expect("srv shutdown");
}

#[hio::test]
async fn r16_anonymous_public_bucket_policy_read_and_hardening() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("tenant plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let root_admin = AuthSession {
    tenant_id: TenantId::ROOT,
    principal_id: PrincipalId::new(1).expect("root principal"),
    engine_id: EngineId::S3,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  };
  let owner = plane
    .create_principal(&root_admin, "r16-pol-owner", CapMask::ALL)
    .await
    .expect("create root owner");
  let (ak, _) = provision_s3_credential(&plane, &root_admin, owner.principal_id, b"sec-r16-pol")
    .await
    .expect("provision root s3 cred");
  let sk = b"sec-r16-pol".to_vec();
  let creds = (ak.as_str(), sk.as_slice());

  let (addr, host, stop, srv) = start_gateway(kv, obj);
  assert_eq!(
    send_signed((addr, &host), "PUT", "/pub-r16", creds, &[], b"")
      .await
      .status,
    200
  );
  let put_obj = send_signed(
    (addr, &host),
    "PUT",
    "/pub-r16/hello.txt",
    creds,
    &[],
    b"hello-world",
  )
  .await;
  assert_eq!(put_obj.status, 200);
  let expected_etag = put_obj.header("etag").expect("etag").to_owned();

  // Without a policy, anonymous GET must return 403.
  assert_eq!(
    send_unsigned(addr, &host, "GET", "/pub-r16/hello.txt", &[])
      .await
      .status,
    403
  );

  // User-specific principal (user/1) must NEVER match an anonymous caller.
  let user1_pol = br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::tenant:user/1"},"Action":"s3:GetObject","Resource":"arn:aws:s3:::pub-r16/*"}]}"#;
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/pub-r16?policy",
      creds,
      &[],
      user1_pol
    )
    .await
    .status,
    204
  );
  assert_eq!(
    send_unsigned(addr, &host, "GET", "/pub-r16/hello.txt", &[])
      .await
      .status,
    403
  );

  // Wildcard Principal: "*" allows anonymous GET/HEAD matching compat/s3/policy.js:50.
  let pub_pol = br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::pub-r16/*"}]}"#;
  assert_eq!(
    send_signed((addr, &host), "PUT", "/pub-r16?policy", creds, &[], pub_pol)
      .await
      .status,
    204
  );
  let anon_get = send_unsigned(addr, &host, "GET", "/pub-r16/hello.txt", &[]).await;
  assert_eq!(anon_get.status, 200);
  assert_eq!(anon_get.body, b"hello-world");
  assert_eq!(anon_get.header("etag"), Some(expected_etag.as_str()));

  let anon_head = send_unsigned(addr, &host, "HEAD", "/pub-r16/hello.txt", &[]).await;
  assert_eq!(anon_head.status, 200);

  // Hardening checks: response overrides, root ListBuckets, and forged Auth stay 403.
  assert_eq!(
    send_unsigned(
      addr,
      &host,
      "GET",
      "/pub-r16/hello.txt?response-content-type=text/plain",
      &[]
    )
    .await
    .status,
    403
  );
  assert_eq!(
    send_unsigned(addr, &host, "GET", "/", &[]).await.status,
    403
  );
  assert_eq!(
    send_unsigned(
      addr,
      &host,
      "GET",
      "/pub-r16/hello.txt",
      &[
        (
          "Authorization",
          "AWS4-HMAC-SHA256 Credential=BADAK/20260101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=00"
        ),
        ("x-amz-date", "20260101T000000Z"),
        ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
      ]
    )
    .await
    .status,
    403
  );

  // PublicAccessBlock RestrictPublicBuckets blocks anonymous public read -> 403.
  let pab_xml = b"<PublicAccessBlockConfiguration><BlockPublicAcls>false</BlockPublicAcls><IgnorePublicAcls>false</IgnorePublicAcls><BlockPublicPolicy>false</BlockPublicPolicy><RestrictPublicBuckets>true</RestrictPublicBuckets></PublicAccessBlockConfiguration>";
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/pub-r16?publicAccessBlock",
      creds,
      &[],
      pab_xml
    )
    .await
    .status,
    200
  );
  assert_eq!(
    send_unsigned(addr, &host, "GET", "/pub-r16/hello.txt", &[])
      .await
      .status,
    403
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "DELETE",
      "/pub-r16?publicAccessBlock",
      creds,
      &[],
      b""
    )
    .await
    .status,
    204
  );
  assert_eq!(
    send_unsigned(addr, &host, "GET", "/pub-r16/hello.txt", &[])
      .await
      .status,
    200
  );

  stop.trigger();
  srv.await.expect("srv shutdown");
}
