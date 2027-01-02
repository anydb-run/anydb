//! Integration tests for controlled S3 policy/PAB/grant/credential/principal caching
//! and zero-stale invalidation across stores and planes.

mod common;
#[path = "common/gw.rs"]
mod gw;

use core::cell::Cell;
use std::{net::SocketAddr, rc::Rc};

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_mock_obj::MemObjStore;
use anydb_s3_gateway::{
  CAP_S3_READ, S3ErrCode, S3Store,
  auth::{QueryParams, revoke_s3_credential},
  provision_s3_credential,
};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn,
  LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_tenant::{AuthSession, CapMask, TriggerCtx};
use anydb_spi_type::{DeadlineMs, EngineId, Epoch, HlcTs, PrincipalId, TenantId};
use common::{send_signed, setup_tenant_owner};
use gw::{assert_s3_err, init_plane, ok_or_fail, start_gateway};

#[derive(Default)]
struct KvCounters {
  txns: Cell<usize>,
  poll_cdc: Cell<usize>,
  get_versioned: Cell<usize>,
}

impl KvCounters {
  fn reset(&self) {
    self.txns.set(0);
    self.poll_cdc.set(0);
    self.get_versioned.set(0);
  }
}

#[derive(Clone)]
struct MeteredKvStore {
  inner: MemKvStore,
  cnt: Rc<KvCounters>,
}

impl MeteredKvStore {
  fn new(inner: MemKvStore) -> Self {
    Self {
      inner,
      cnt: Rc::new(KvCounters::default()),
    }
  }
}

struct MeteredTxn(MemKvTxn);

impl KvTxn for MeteredTxn {
  fn start_ts(&self) -> HlcTs {
    self.0.start_ts()
  }
  async fn get(&self, key: &[u8], dl: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.0.get(key, dl).await
  }
  async fn batch_get(
    &self,
    keys: &[&[u8]],
    dl: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.0.batch_get(keys, dl).await
  }
  async fn scan(&self, r: &KeyRange, dl: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.0.scan(r, dl).await
  }
  async fn scan_into(
    &self,
    r: &KeyRange,
    out: &mut KvBatch,
    dl: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.0.scan_into(r, out, dl).await
  }
  fn put(&mut self, k: Vec<u8>, v: Vec<u8>) -> KvResult<()> {
    self.0.put(k, v)
  }
  fn put_cond(&mut self, k: Vec<u8>, v: Vec<u8>, c: WriteCond) -> KvResult<()> {
    self.0.put_cond(k, v, c)
  }
  fn delete(&mut self, k: Vec<u8>) -> KvResult<()> {
    self.0.delete(k)
  }
  fn delete_cond(&mut self, k: Vec<u8>, c: WriteCond) -> KvResult<()> {
    self.0.delete_cond(k, c)
  }
  fn set_txn_source(&mut self, src: u64) {
    self.0.set_txn_source(src);
  }
  async fn lock_keys(
    &mut self,
    keys: &[&[u8]],
    m: LockMode,
    w: LockWaitPolicy,
    dl: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.0.lock_keys(keys, m, w, dl).await
  }
  async fn unlock_keys(&mut self, keys: &[&[u8]]) -> KvResult<()> {
    self.0.unlock_keys(keys).await
  }
  async fn commit(self, fences: &[ShardFence], dl: Option<DeadlineMs>) -> KvResult<CommitRes> {
    self.0.commit(fences, dl).await
  }
  async fn rollback(self) -> KvResult<()> {
    self.0.rollback().await
  }
}

impl KvStore for MeteredKvStore {
  type Txn = MeteredTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, ts, dl).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.cnt.get_versioned.set(self.cnt.get_versioned.get() + 1);
    self.inner.get_versioned(key, ts, dl).await
  }

  async fn batch_get(
    &self,
    keys: &[&[u8]],
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(keys, ts, dl).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, ts, dl).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    ts: Option<HlcTs>,
    out: &mut KvBatch,
    dl: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, ts, out, dl).await
  }

  async fn write_batch(
    &self,
    fences: &[ShardFence],
    items: &[WriteItem],
    dl: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fences, items, dl).await
  }

  async fn delete_range(
    &self,
    fences: &[ShardFence],
    start: &[u8],
    end: &[u8],
    dl: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.inner.delete_range(fences, start, end, dl).await
  }

  async fn begin(&self, dl: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    self.cnt.txns.set(self.cnt.txns.get() + 1);
    Ok(MeteredTxn(self.inner.begin(dl).await?))
  }
}

impl CdcSource for MeteredKvStore {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    dl: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.cnt.poll_cdc.set(self.cnt.poll_cdc.get() + 1);
    self.inner.poll_cdc(after, limit, dl).await
  }
}

fn read_sess(tid: TenantId, raw_pid: u64) -> AuthSession {
  AuthSession {
    tenant_id: tid,
    principal_id: ok_or_fail(PrincipalId::new(raw_pid).ok_or("pid"), "pid"),
    engine_id: EngineId::S3,
    cap_mask: CapMask::from_raw(CAP_S3_READ),
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  }
}

fn bkt_policy(effect: &str, tid: TenantId, pid: u64, bkt: &str) -> String {
  format!(
    r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"{effect}","Principal":{{"AWS":"arn:aws:iam::{}:user/{pid}"}},"Action":"s3:*","Resource":["arn:aws:s3:::{bkt}","arn:aws:s3:::{bkt}/*"]}}]}}"#,
    tid.get()
  )
}

async fn assert_req(
  ep: (SocketAddr, &str),
  method: &str,
  path: &str,
  creds: (&str, &[u8]),
  body: &[u8],
  want: u16,
) {
  assert_eq!(
    send_signed(ep, method, path, creds, &[], body).await.status,
    want
  );
}

#[hio::test]
async fn compiled_policy_and_pab_cache_reuse_and_cross_store_invalidation() {
  let raw_kv = MemKvStore::new();
  let metered_kv = MeteredKvStore::new(raw_kv.clone());
  let plane = init_plane(raw_kv).await;
  let (tid, owner_sess, ak, sk) =
    setup_tenant_owner(&plane, "pol-cache-t", "polcache", b"sec-polcache").await;
  let reader = ok_or_fail(
    plane
      .create_principal(&owner_sess, "reader-pol", CapMask::from_raw(CAP_S3_READ))
      .await,
    "create reader",
  );
  let reader_sess = read_sess(tid, reader.principal_id);
  let (r_ak, _) = ok_or_fail(
    provision_s3_credential(&plane, &owner_sess, reader.principal_id, b"sec-reader").await,
    "provision reader cred",
  );
  let owner_creds = (ak.as_str(), sk.as_slice());
  let reader_creds = (r_ak.as_str(), b"sec-reader".as_slice());

  let store = ok_or_fail(
    S3Store::new(metered_kv.clone(), MemObjStore::new()),
    "create store",
  );
  let (addr, host, stop, srv) = start_gateway(metered_kv.clone(), None).await;
  let ep = (addr, host.as_str());
  assert_req(ep, "PUT", "/pol-bkt", owner_creds, b"", 200).await;
  assert_req(
    ep,
    "PUT",
    "/pol-bkt/doc.txt",
    owner_creds,
    b"hello-policy",
    200,
  )
  .await;

  // Public policy allows ungranted reader; warm standalone store then gateway right before reset.
  let pub_allow = br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:*","Resource":["arn:aws:s3:::pol-bkt","arn:aws:s3:::pol-bkt/*"]}]}"#;
  assert_req(ep, "PUT", "/pol-bkt?policy", owner_creds, pub_allow, 204).await;
  let empty_q = QueryParams::default();
  assert!(
    store
      .list_objects(&reader_sess, "pol-bkt", &empty_q)
      .await
      .is_ok()
  );
  assert_req(ep, "GET", "/pol-bkt/doc.txt", reader_creds, b"", 200).await;

  // Warm steady-state request must execute zero KV transactions and zero CDC polls.
  metered_kv.cnt.reset();
  let warm_resp = send_signed(
    (addr, &host),
    "GET",
    "/pol-bkt/doc.txt",
    reader_creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(warm_resp.status, 200);
  assert_eq!(warm_resp.body, b"hello-policy");
  assert_eq!(metered_kv.cnt.txns.get(), 0);
  assert_eq!(metered_kv.cnt.poll_cdc.get(), 0);
  assert!(metered_kv.cnt.get_versioned.get() > 0);

  // Mutating PublicAccessBlock (RestrictPublicBuckets=true) invalidates cached public policy immediately.
  let pab_restrict = b"<PublicAccessBlockConfiguration><BlockPublicAcls>false</BlockPublicAcls><IgnorePublicAcls>false</IgnorePublicAcls><BlockPublicPolicy>false</BlockPublicPolicy><RestrictPublicBuckets>true</RestrictPublicBuckets></PublicAccessBlockConfiguration>";
  assert_req(
    ep,
    "PUT",
    "/pol-bkt?publicAccessBlock",
    owner_creds,
    pab_restrict,
    200,
  )
  .await;
  assert_s3_err(
    &send_signed(ep, "GET", "/pol-bkt/doc.txt", reader_creds, &[], b"").await,
    403,
    "AccessDenied",
    "PAB RestrictPublicBuckets must reject immediately",
  );
  assert!(
    store
      .list_objects(&reader_sess, "pol-bkt", &empty_q)
      .await
      .is_err(),
    "cross-store PAB update must take effect immediately"
  );

  // Deleting PublicAccessBlock restores public policy immediately.
  assert_req(
    ep,
    "DELETE",
    "/pol-bkt?publicAccessBlock",
    owner_creds,
    b"",
    204,
  )
  .await;
  assert_req(ep, "GET", "/pol-bkt/doc.txt", reader_creds, b"", 200).await;

  // Cross-store policy update to explicit Deny invalidates standalone store immediately.
  let deny_pol = bkt_policy("Deny", tid, reader.principal_id, "pol-bkt");
  assert_req(
    ep,
    "PUT",
    "/pol-bkt?policy",
    owner_creds,
    deny_pol.as_bytes(),
    204,
  )
  .await;
  assert!(
    store
      .list_objects(&reader_sess, "pol-bkt", &empty_q)
      .await
      .is_err(),
    "cross-store policy Deny must invalidate immediately"
  );

  // Deleting policy falls back to RBAC immediately (ungranted reader denied).
  assert_req(ep, "DELETE", "/pol-bkt?policy", owner_creds, b"", 204).await;
  assert!(
    store
      .list_objects(&reader_sess, "pol-bkt", &empty_q)
      .await
      .is_err()
  );

  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn grant_credential_and_principal_cache_reuse_and_invalidation() {
  let raw_kv = MemKvStore::new();
  let metered_kv = MeteredKvStore::new(raw_kv.clone());
  let plane = init_plane(raw_kv).await;
  let (tid, owner_sess, ak, sk) =
    setup_tenant_owner(&plane, "grant-cache-t", "grantcache", b"sec-grant").await;
  let reader = ok_or_fail(
    plane
      .create_principal(&owner_sess, "reader-grant", CapMask::from_raw(CAP_S3_READ))
      .await,
    "create reader",
  );
  let (r_ak, _) = ok_or_fail(
    provision_s3_credential(&plane, &owner_sess, reader.principal_id, b"sec-rg").await,
    "provision reader",
  );
  let owner_creds = (ak.as_str(), sk.as_slice());
  let reader_creds = (r_ak.as_str(), b"sec-rg".as_slice());

  let (addr, host, stop, srv) = start_gateway(metered_kv.clone(), None).await;
  let ep = (addr, host.as_str());
  assert_req(ep, "PUT", "/grant-bkt", owner_creds, b"", 200).await;
  assert_req(
    ep,
    "PUT",
    "/grant-bkt/obj.txt",
    owner_creds,
    b"grant-body",
    200,
  )
  .await;

  let bucket_res = ok_or_fail(
    ok_or_fail(
      plane
        .resource_by_name(tid, "default", EngineId::S3.get(), "grant-bkt")
        .await,
      "lookup bucket",
    )
    .ok_or("missing bucket"),
    "bucket exists",
  );
  ok_or_fail(
    plane
      .create_grant(
        &owner_sess,
        bucket_res.resource_id,
        reader.principal_id,
        CapMask::from_raw(CAP_S3_READ),
      )
      .await,
    "grant read",
  );

  // Warm request populates credential, principal, resource, and grant caches.
  let first = send_signed(
    (addr, &host),
    "GET",
    "/grant-bkt/obj.txt",
    reader_creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(first.status, 200);
  assert_eq!(first.body, b"grant-body");

  metered_kv.cnt.reset();
  let warm = send_signed(
    (addr, &host),
    "GET",
    "/grant-bkt/obj.txt",
    reader_creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(warm.status, 200);
  assert_eq!(metered_kv.cnt.txns.get(), 0, "warm auth opens zero txns");
  assert_eq!(metered_kv.cnt.poll_cdc.get(), 0);
  assert!(metered_kv.cnt.get_versioned.get() >= 3);

  // Downgrade grant on separate `plane` -> gateway must deny immediately (0ms).
  ok_or_fail(
    plane
      .create_grant(
        &owner_sess,
        bucket_res.resource_id,
        reader.principal_id,
        CapMask::EMPTY,
      )
      .await,
    "revoke bucket grant",
  );
  assert_s3_err(
    &send_signed(
      (addr, &host),
      "GET",
      "/grant-bkt/obj.txt",
      reader_creds,
      &[],
      b"",
    )
    .await,
    403,
    "AccessDenied",
    "downgraded grant must deny immediately",
  );

  // Restore grant -> gateway must allow immediately.
  ok_or_fail(
    plane
      .create_grant(
        &owner_sess,
        bucket_res.resource_id,
        reader.principal_id,
        CapMask::from_raw(CAP_S3_READ),
      )
      .await,
    "restore grant",
  );
  assert_req(ep, "GET", "/grant-bkt/obj.txt", reader_creds, b"", 200).await;

  // Exercise `aws:username` (needs_principal_name) via KeyVersion-validated get_principal.
  let uname_pol = format!(
    r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":"arn:aws:iam::{}:user/reader-grant"}},"Action":"s3:*","Resource":["arn:aws:s3:::grant-bkt","arn:aws:s3:::grant-bkt/*"],"Condition":{{"StringEquals":{{"aws:username":"reader-grant"}}}}}}]}}"#,
    tid.get()
  );
  assert_req(
    ep,
    "PUT",
    "/grant-bkt?policy",
    owner_creds,
    uname_pol.as_bytes(),
    204,
  )
  .await;
  assert_req(ep, "GET", "/grant-bkt/obj.txt", reader_creds, b"", 200).await;
  metered_kv.cnt.reset();
  assert_req(ep, "GET", "/grant-bkt/obj.txt", reader_creds, b"", 200).await;
  assert_eq!(metered_kv.cnt.txns.get(), 0);
  assert_eq!(metered_kv.cnt.poll_cdc.get(), 0);

  // Disable principal on separate `plane` -> gateway must deny immediately.
  ok_or_fail(
    plane
      .disable_principal(&owner_sess, reader.principal_id)
      .await,
    "disable principal",
  );
  assert_s3_err(
    &send_signed(
      (addr, &host),
      "GET",
      "/grant-bkt/obj.txt",
      reader_creds,
      &[],
      b"",
    )
    .await,
    403,
    "AccessDenied",
    "disabled principal must deny immediately",
  );

  // Revoke owner's credential on separate `plane` -> gateway must reject immediately.
  assert!(ok_or_fail(
    revoke_s3_credential(&plane, &owner_sess, &ak).await,
    "revoke owner cred"
  ));
  assert_s3_err(
    &send_signed(
      (addr, &host),
      "GET",
      "/grant-bkt/obj.txt",
      owner_creds,
      &[],
      b"",
    )
    .await,
    403,
    "InvalidAccessKeyId",
    "revoked credential must fail immediately",
  );

  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn empty_policy_cache_does_not_bypass_cross_instance_deny_or_allow() {
  let raw_kv = MemKvStore::new();
  let plane = init_plane(raw_kv.clone()).await;
  let (tid, owner_sess, ak, sk) =
    setup_tenant_owner(&plane, "empty-pol-t", "emptypol", b"sec-emptypol").await;
  let reader = ok_or_fail(
    plane
      .create_principal(&owner_sess, "reader-empty", CapMask::from_raw(CAP_S3_READ))
      .await,
    "create reader",
  );
  let outsider = ok_or_fail(
    plane
      .create_principal(
        &owner_sess,
        "outsider-empty",
        CapMask::from_raw(CAP_S3_READ),
      )
      .await,
    "create outsider",
  );
  let reader_sess = read_sess(tid, reader.principal_id);
  let outsider_sess = read_sess(tid, outsider.principal_id);
  let owner_creds = (ak.as_str(), sk.as_slice());

  let store_a = ok_or_fail(S3Store::new(raw_kv.clone(), MemObjStore::new()), "store A");
  let (addr, host, stop, srv) = start_gateway(raw_kv.clone(), None).await;
  let req_a = (addr, host.as_str());
  assert_req(req_a, "PUT", "/empty-pol-bkt", owner_creds, b"", 200).await;
  let bkt_res = ok_or_fail(
    ok_or_fail(
      plane
        .resource_by_name(tid, "default", EngineId::S3.get(), "empty-pol-bkt")
        .await,
      "lookup bkt",
    )
    .ok_or("missing bkt"),
    "bkt exists",
  );
  ok_or_fail(
    plane
      .create_grant(
        &owner_sess,
        bkt_res.resource_id,
        reader.principal_id,
        CapMask::from_raw(CAP_S3_READ),
      )
      .await,
    "grant reader",
  );

  // Warm Instance A while no policy exists: reader allowed via RBAC, outsider denied.
  let q = QueryParams::default();
  assert!(
    store_a
      .list_objects(&reader_sess, "empty-pol-bkt", &q)
      .await
      .is_ok()
  );
  let err = store_a
    .list_objects(&outsider_sess, "empty-pol-bkt", &q)
    .await
    .err();
  assert_eq!(err.map(|e| e.code()), Some(S3ErrCode::AccessDenied));

  // Instance B writes ExplicitDeny -> Instance A must deny reader immediately (0ms).
  let deny_pol = bkt_policy("Deny", tid, reader.principal_id, "empty-pol-bkt");
  let r = send_signed(
    req_a,
    "PUT",
    "/empty-pol-bkt?policy",
    owner_creds,
    &[],
    deny_pol.as_bytes(),
  )
  .await;
  assert_eq!(r.status, 204);
  let deny_err = store_a
    .list_objects(&reader_sess, "empty-pol-bkt", &q)
    .await
    .err();
  assert_eq!(deny_err.map(|e| e.code()), Some(S3ErrCode::AccessDenied));

  // Delete policy, re-probe no-policy state on Instance A, then Allow outsider on Instance B.
  let del = send_signed(
    req_a,
    "DELETE",
    "/empty-pol-bkt?policy",
    owner_creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(del.status, 204);
  assert!(
    store_a
      .list_objects(&reader_sess, "empty-pol-bkt", &q)
      .await
      .is_ok()
  );
  assert!(
    store_a
      .list_objects(&outsider_sess, "empty-pol-bkt", &q)
      .await
      .is_err()
  );
  let allow_pol = bkt_policy("Allow", tid, outsider.principal_id, "empty-pol-bkt");
  let r2 = send_signed(
    req_a,
    "PUT",
    "/empty-pol-bkt?policy",
    owner_creds,
    &[],
    allow_pol.as_bytes(),
  )
  .await;
  assert_eq!(r2.status, 204);
  assert!(
    store_a
      .list_objects(&outsider_sess, "empty-pol-bkt", &q)
      .await
      .is_ok(),
    "Instance A must enforce cross-instance Allow immediately"
  );

  stop.trigger();
  let _ = srv.await;
}
