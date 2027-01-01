//! Focused regression tests for PutObject RTT/extra-meta reductions and parallel policy/principal checks.

mod common;
#[path = "common/gw.rs"]
mod gw;

use core::cell::Cell;
use std::rc::Rc;

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_obj_s3::{
  INLINE_MAX_BYTE, PACK_MAX_BYTE,
  key::{OBJ_EXTRA_META, OBJ_OBJECT_VERSION, OBJ_PREFIX, OBJ_VERSION_META, OBJ_WRITE_INTENT},
};
use anydb_s3_gateway::{CAP_S3_READ, provision_s3_credential};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn,
  LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_tenant::CapMask;
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs};
use common::{send_signed, setup_tenant_owner};
use gw::{assert_s3_err, init_plane, ok_or_fail, start_gateway};
use hio_exec::yield_now;

#[derive(Default)]
struct RttCounters {
  extra_meta_reads: Cell<usize>,
  txn_intent_gets: Cell<usize>,
  max_txn_batch_get_len: Cell<usize>,
  yield_on_reads: Cell<bool>,
  in_flight_reads: Cell<usize>,
  max_concurrent_reads: Cell<usize>,
}

impl RttCounters {
  fn reset(&self) {
    self.extra_meta_reads.set(0);
    self.txn_intent_gets.set(0);
    self.max_txn_batch_get_len.set(0);
    self.in_flight_reads.set(0);
    self.max_concurrent_reads.set(0);
  }

  fn note_key(&self, key: &[u8]) {
    if key.starts_with(&[OBJ_PREFIX, OBJ_EXTRA_META]) {
      self.extra_meta_reads.set(self.extra_meta_reads.get() + 1);
    }
  }

  fn enter_read(&self) -> ReadFlightGuard<'_> {
    let cur = self.in_flight_reads.get() + 1;
    self.in_flight_reads.set(cur);
    if cur > self.max_concurrent_reads.get() {
      self.max_concurrent_reads.set(cur);
    }
    ReadFlightGuard(self)
  }
}

struct ReadFlightGuard<'a>(&'a RttCounters);

impl Drop for ReadFlightGuard<'_> {
  fn drop(&mut self) {
    self
      .0
      .in_flight_reads
      .set(self.0.in_flight_reads.get().saturating_sub(1));
  }
}

#[derive(Clone)]
struct RttMeteredKvStore {
  inner: MemKvStore,
  cnt: Rc<RttCounters>,
}

impl RttMeteredKvStore {
  fn new(inner: MemKvStore) -> Self {
    Self {
      inner,
      cnt: Rc::new(RttCounters::default()),
    }
  }
}

struct RttMeteredTxn {
  inner: MemKvTxn,
  cnt: Rc<RttCounters>,
}

impl KvTxn for RttMeteredTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], dl: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.cnt.note_key(key);
    if key.starts_with(&[OBJ_PREFIX, OBJ_WRITE_INTENT]) {
      self
        .cnt
        .txn_intent_gets
        .set(self.cnt.txn_intent_gets.get() + 1);
    }
    let _g = self.cnt.enter_read();
    if self.cnt.yield_on_reads.get() {
      yield_now().await;
    }
    self.inner.get(key, dl).await
  }

  async fn batch_get(
    &self,
    keys: &[&[u8]],
    dl: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    for k in keys {
      self.cnt.note_key(k);
    }
    if keys.len() > self.cnt.max_txn_batch_get_len.get() {
      self.cnt.max_txn_batch_get_len.set(keys.len());
    }
    let _g = self.cnt.enter_read();
    if self.cnt.yield_on_reads.get() {
      yield_now().await;
    }
    self.inner.batch_get(keys, dl).await
  }

  async fn scan(&self, r: &KeyRange, dl: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(r, dl).await
  }

  async fn scan_into(
    &self,
    r: &KeyRange,
    out: &mut KvBatch,
    dl: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(r, out, dl).await
  }

  fn put(&mut self, k: Vec<u8>, v: Vec<u8>) -> KvResult<()> {
    self.inner.put(k, v)
  }

  fn put_cond(&mut self, k: Vec<u8>, v: Vec<u8>, c: WriteCond) -> KvResult<()> {
    self.inner.put_cond(k, v, c)
  }

  fn delete(&mut self, k: Vec<u8>) -> KvResult<()> {
    self.inner.delete(k)
  }

  fn delete_cond(&mut self, k: Vec<u8>, c: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(k, c)
  }

  fn set_txn_source(&mut self, src: u64) {
    self.inner.set_txn_source(src);
  }

  async fn lock_keys(
    &mut self,
    keys: &[&[u8]],
    m: LockMode,
    w: LockWaitPolicy,
    dl: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(keys, m, w, dl).await
  }

  async fn unlock_keys(&mut self, keys: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(keys).await
  }

  async fn commit(self, fences: &[ShardFence], dl: Option<DeadlineMs>) -> KvResult<CommitRes> {
    self.inner.commit(fences, dl).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for RttMeteredKvStore {
  type Txn = RttMeteredTxn;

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
    self.cnt.note_key(key);
    let _g = self.cnt.enter_read();
    if self.cnt.yield_on_reads.get() {
      yield_now().await;
    }
    self.inner.get(key, ts, dl).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.cnt.note_key(key);
    let _g = self.cnt.enter_read();
    if self.cnt.yield_on_reads.get() {
      yield_now().await;
    }
    self.inner.get_versioned(key, ts, dl).await
  }

  async fn batch_get(
    &self,
    keys: &[&[u8]],
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    for k in keys {
      self.cnt.note_key(k);
    }
    let _g = self.cnt.enter_read();
    if self.cnt.yield_on_reads.get() {
      yield_now().await;
    }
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
    Ok(RttMeteredTxn {
      inner: self.inner.begin(dl).await?,
      cnt: Rc::clone(&self.cnt),
    })
  }
}

impl CdcSource for RttMeteredKvStore {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    dl: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, dl).await
  }
}

#[hio::test]
async fn put_skips_extra_meta_reads_and_overlaps_commit_checks() {
  let raw_kv = MemKvStore::new();
  let metered = RttMeteredKvStore::new(raw_kv.clone());
  let plane = init_plane(raw_kv).await;
  let (_tid, _owner_sess, ak, sk) =
    setup_tenant_owner(&plane, "put-rtt-t", "putrtt", b"sec-put-rtt").await;
  let creds = (ak.as_str(), sk.as_slice());

  let (addr, host, stop, srv) = start_gateway(metered.clone(), None).await;
  let ep = (addr, host.as_str());
  assert_eq!(
    send_signed(ep, "PUT", "/put-rtt-bkt", creds, &[], b"")
      .await
      .status,
    200
  );

  let inline_body = b"inline-v1".to_vec();
  let pack_body = vec![b'P'; (INLINE_MAX_BYTE as usize) + 512];
  let stream_body = vec![b'S'; (PACK_MAX_BYTE as usize) + 1_024];

  // Unconditional PUTs across inline, pack, and stream tiers read zero ObjectExtraMeta rows,
  // issue zero standalone WriteIntent txn.get calls, and overlap publication checks with txn reads.
  metered.cnt.yield_on_reads.set(true);
  for (key, body, expect_batched) in [
    ("in.bin", inline_body.as_slice(), false),
    ("pk.bin", pack_body.as_slice(), true),
    ("st.bin", stream_body.as_slice(), true),
  ] {
    metered.cnt.reset();
    let put = send_signed(ep, "PUT", &format!("/put-rtt-bkt/{key}"), creds, &[], body).await;
    assert_eq!(put.status, 200, "put {key}: {}", put.body_str());
    assert_eq!(
      metered.cnt.extra_meta_reads.get(),
      0,
      "unconditional PUT {key} must not read ObjectExtraMeta"
    );
    assert_eq!(
      metered.cnt.txn_intent_gets.get(),
      0,
      "PUT {key} must batch write-intent with cur_key"
    );
    if expect_batched {
      assert!(
        metered.cnt.max_txn_batch_get_len.get() >= 2,
        "pack/stream PUT {key} must batch cur_key + intent_key"
      );
      assert!(
        metered.cnt.max_concurrent_reads.get() >= 3,
        "PUT {key} must overlap check_locked_bucket, CFG_QUOTA, and txn batch_get"
      );
    }
  }
  metered.cnt.yield_on_reads.set(false);

  // Conditional PUTs (If-Match / If-None-Match) and inline GET/HEAD reads also skip ObjectExtraMeta reads.
  for key in ["in.bin", "pk.bin", "st.bin"] {
    metered.cnt.reset();
    let get_r = send_signed(ep, "GET", &format!("/put-rtt-bkt/{key}"), creds, &[], b"").await;
    assert_eq!(get_r.status, 200);
    let head_r = send_signed(ep, "HEAD", &format!("/put-rtt-bkt/{key}"), creds, &[], b"").await;
    assert_eq!(head_r.status, 200);
    assert_eq!(
      metered.cnt.extra_meta_reads.get(),
      0,
      "inline GET/HEAD {key} must not read ObjectExtraMeta"
    );
  }
  for sub in [OBJ_EXTRA_META, OBJ_OBJECT_VERSION, OBJ_VERSION_META] {
    let rows = ok_or_fail(
      metered
        .scan(
          &KeyRange::forward(vec![OBJ_PREFIX, sub], vec![OBJ_PREFIX, sub + 1], 16),
          None,
          None,
        )
        .await,
      "scan unversioned omitted subdomains",
    );
    assert!(
      rows.is_empty(),
      "unversioned bucket must omit subdomain 0x{sub:02x}, found {}",
      rows.len()
    );
  }
  let head_in = send_signed(ep, "HEAD", "/put-rtt-bkt/in.bin", creds, &[], b"").await;
  assert_eq!(head_in.status, 200);
  let etag_in = ok_or_fail(head_in.header("etag").ok_or("etag"), "etag").to_owned();

  metered.cnt.reset();
  let cond_ok = send_signed(
    ep,
    "PUT",
    "/put-rtt-bkt/in.bin",
    creds,
    &[("If-Match", &etag_in)],
    b"inline-v2",
  )
  .await;
  assert_eq!(cond_ok.status, 200);
  assert_eq!(metered.cnt.extra_meta_reads.get(), 0);
  assert_eq!(
    send_signed(ep, "GET", "/put-rtt-bkt/in.bin", creds, &[], b"")
      .await
      .body,
    b"inline-v2"
  );

  assert_s3_err(
    &send_signed(
      ep,
      "PUT",
      "/put-rtt-bkt/in.bin",
      creds,
      &[("If-Match", &etag_in)],
      b"stale",
    )
    .await,
    412,
    "PreconditionFailed",
    "stale If-Match must reject",
  );
  assert_s3_err(
    &send_signed(
      ep,
      "PUT",
      "/put-rtt-bkt/in.bin",
      creds,
      &[("If-None-Match", "*")],
      b"dup",
    )
    .await,
    412,
    "PreconditionFailed",
    "If-None-Match * on existing key must reject",
  );
  assert_eq!(
    send_signed(
      ep,
      "PUT",
      "/put-rtt-bkt/brand-new.bin",
      creds,
      &[("If-None-Match", "*")],
      b"fresh",
    )
    .await
    .status,
    200
  );

  // Unconditional shrinking overwrite under tight bucket quota succeeds without reading ObjectExtraMeta.
  assert_eq!(
    send_signed(ep, "PUT", "/put-rtt-quota-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let quota_xml = b"<QuotaConfiguration><MaxLogicalBytes>100</MaxLogicalBytes><MaxObjectCount>10</MaxObjectCount></QuotaConfiguration>";
  assert_eq!(
    send_signed(ep, "PUT", "/put-rtt-quota-bkt?quota", creds, &[], quota_xml)
      .await
      .status,
    200
  );
  assert_eq!(
    send_signed(
      ep,
      "PUT",
      "/put-rtt-quota-bkt/q.bin",
      creds,
      &[],
      &[0x11u8; 80]
    )
    .await
    .status,
    200
  );
  metered.cnt.reset();
  let shrink = send_signed(
    ep,
    "PUT",
    "/put-rtt-quota-bkt/q.bin",
    creds,
    &[],
    &[0x22u8; 50],
  )
  .await;
  assert_eq!(shrink.status, 200, "shrinking overwrite under quota failed");
  assert_eq!(
    metered.cnt.extra_meta_reads.get(),
    0,
    "quota overwrite must only read ObjectCurrentRecord"
  );
  assert_eq!(
    send_signed(ep, "GET", "/put-rtt-quota-bkt/q.bin", creds, &[], b"")
      .await
      .body,
    &[0x22u8; 50]
  );

  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn policy_with_principal_name_overlaps_reads_and_enforces_invalidation() {
  let raw_kv = MemKvStore::new();
  let metered = RttMeteredKvStore::new(raw_kv.clone());
  let plane = init_plane(raw_kv).await;
  let (tid, owner_sess, ak, sk) =
    setup_tenant_owner(&plane, "pol-rtt-t", "polrtt", b"sec-pol-rtt").await;
  let reader = ok_or_fail(
    plane
      .create_principal(&owner_sess, "alice-rtt", CapMask::from_raw(CAP_S3_READ))
      .await,
    "create reader",
  );
  let (r_ak, _) = ok_or_fail(
    provision_s3_credential(&plane, &owner_sess, reader.principal_id, b"sec-alice").await,
    "provision reader cred",
  );
  let owner_creds = (ak.as_str(), sk.as_slice());
  let reader_creds = (r_ak.as_str(), b"sec-alice".as_slice());

  let (addr, host, stop, srv) = start_gateway(metered.clone(), None).await;
  let ep = (addr, host.as_str());
  assert_eq!(
    send_signed(ep, "PUT", "/pol-rtt-bkt", owner_creds, &[], b"")
      .await
      .status,
    200
  );
  assert_eq!(
    send_signed(ep, "PUT", "/pol-rtt-bkt/doc.txt", owner_creds, &[], b"ok")
      .await
      .status,
    200
  );

  // Public policy with aws:username requires both PAB validation and get_principal.
  let pub_uname_pol = br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::pol-rtt-bkt/*","Condition":{"StringEquals":{"aws:username":"alice-rtt"}}}]}"#;
  assert_eq!(
    send_signed(
      ep,
      "PUT",
      "/pol-rtt-bkt?policy",
      owner_creds,
      &[],
      pub_uname_pol
    )
    .await
    .status,
    204
  );

  // Warm PolicyCache + TenantPlane caches, then observe parallel overlap on steady-state hit.
  assert_eq!(
    send_signed(ep, "GET", "/pol-rtt-bkt/doc.txt", reader_creds, &[], b"")
      .await
      .status,
    200
  );
  metered.cnt.reset();
  metered.cnt.yield_on_reads.set(true);
  let warm = send_signed(ep, "GET", "/pol-rtt-bkt/doc.txt", reader_creds, &[], b"").await;
  metered.cnt.yield_on_reads.set(false);
  assert_eq!(warm.status, 200);
  assert_eq!(warm.body, b"ok");
  assert!(
    metered.cnt.max_concurrent_reads.get() >= 3,
    "warm public aws:username policy must overlap grant/policy/pab/principal reads, got {}",
    metered.cnt.max_concurrent_reads.get()
  );

  // Also test private policy with aws:username (`is_public == false`, `needs_principal_name == true`).
  let priv_uname_pol = format!(
    r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":{{"AWS":"arn:aws:iam::{}:user/{}"}},"Action":"s3:GetObject","Resource":"arn:aws:s3:::pol-rtt-bkt/*","Condition":{{"StringEquals":{{"aws:username":"alice-rtt"}}}}}}]}}"#,
    tid.get(),
    reader.principal_id
  );
  assert_eq!(
    send_signed(
      ep,
      "PUT",
      "/pol-rtt-bkt?policy",
      owner_creds,
      &[],
      priv_uname_pol.as_bytes()
    )
    .await
    .status,
    204
  );
  assert_eq!(
    send_signed(ep, "GET", "/pol-rtt-bkt/doc.txt", reader_creds, &[], b"")
      .await
      .status,
    200
  );

  // Disabling principal on another plane must deny immediately.
  ok_or_fail(
    plane
      .disable_principal(&owner_sess, reader.principal_id)
      .await,
    "disable reader",
  );
  assert_s3_err(
    &send_signed(ep, "GET", "/pol-rtt-bkt/doc.txt", reader_creds, &[], b"").await,
    403,
    "AccessDenied",
    "disabled principal must be rejected immediately",
  );

  stop.trigger();
  let _ = srv.await;
}
