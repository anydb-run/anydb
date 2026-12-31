//! Regression tests for PF2_07: a warmed signed S3 request must reuse tenant and
//! rule caches without redundant tenant-state KV transactions, while gate
//! suspension and credential revocation still take effect immediately.

mod common;

use core::{cell::Cell, net::SocketAddr, time::Duration};
use std::rc::Rc;

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_rel_sys::{TenantRow, TriggerRuleRecord};
use anydb_s3_gateway::{S3GatewayCfg, auth::revoke_s3_credential, bind_s3_gateway};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn,
  LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::RelRow;
use anydb_spi_tenant::AuthSession;
use anydb_spi_type::{DeadlineMs, EngineMask, Epoch, HlcTs, TenantId};
use anydb_tenant::{TenantMeta, TenantPlane};
use common::{HttpResp, send_signed, setup_tenant_owner};
use hio::{spawn_local, time::sleep};

const STALE_WAIT_MS: u64 = 70;

fn table_of_row_key(key: &[u8]) -> Option<u64> {
  if key.first() != Some(&b's') {
    return None;
  }
  let shard_len = usize::from(*key.get(1)?);
  let off = 2 + shard_len;
  let bytes: [u8; 8] = key.get(off..off + 8)?.try_into().ok()?;
  Some(u64::from_be_bytes(bytes))
}

fn is_rule_scan(range: &KeyRange) -> bool {
  table_of_row_key(&range.start) == Some(TriggerRuleRecord::TABLE.get())
}

fn is_tenant_state_key(key: &[u8]) -> bool {
  matches!(
    table_of_row_key(key),
    Some(table) if table == TenantRow::TABLE.get() || table == TriggerRuleRecord::TABLE.get()
  )
}

#[derive(Default)]
struct Counters {
  poll_cdc: Cell<usize>,
  tenant_txn_reads: Cell<usize>,
  rule_scans: Cell<usize>,
}

impl Counters {
  fn reset(&self) {
    self.poll_cdc.set(0);
    self.tenant_txn_reads.set(0);
    self.rule_scans.set(0);
  }
}

#[derive(Clone)]
struct CountingKvStore {
  inner: MemKvStore,
  cnt: Rc<Counters>,
}

impl CountingKvStore {
  fn new(inner: MemKvStore) -> Self {
    Self {
      inner,
      cnt: Rc::new(Counters::default()),
    }
  }
  fn reset(&self) {
    self.cnt.reset();
  }
  fn poll_cdc_calls(&self) -> usize {
    self.cnt.poll_cdc.get()
  }
  fn tenant_txn_reads(&self) -> usize {
    self.cnt.tenant_txn_reads.get()
  }
  fn rule_scans(&self) -> usize {
    self.cnt.rule_scans.get()
  }
}

struct CountingTxn {
  inner: MemKvTxn,
  cnt: Rc<Counters>,
}

impl CountingTxn {
  fn count_read_key(&self, key: &[u8]) {
    if is_tenant_state_key(key) {
      self
        .cnt
        .tenant_txn_reads
        .set(self.cnt.tenant_txn_reads.get() + 1);
    }
  }

  fn count_scan(&self, range: &KeyRange) {
    if is_tenant_state_key(&range.start) {
      self
        .cnt
        .tenant_txn_reads
        .set(self.cnt.tenant_txn_reads.get() + 1);
    }
    if is_rule_scan(range) {
      self.cnt.rule_scans.set(self.cnt.rule_scans.get() + 1);
    }
  }
}

macro_rules! fwd_txn_writes {
  ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
    $(fn $name(&mut self, $($arg: $ty),*) -> $ret { self.inner.$name($($arg),*) })*
  };
}

impl KvTxn for CountingTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }
  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.count_read_key(key);
    self.inner.get(key, deadline).await
  }
  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    for key in key_li {
      self.count_read_key(key);
    }
    self.inner.batch_get(key_li, deadline).await
  }
  fwd_txn_writes! {
    put(k: Vec<u8>, v: Vec<u8>) -> KvResult<()>;
    put_cond(k: Vec<u8>, v: Vec<u8>, c: WriteCond) -> KvResult<()>;
    delete(k: Vec<u8>) -> KvResult<()>;
    delete_cond(k: Vec<u8>, c: WriteCond) -> KvResult<()>;
  }
  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }
  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.count_scan(range);
    self.inner.scan(range, deadline).await
  }
  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.count_scan(range);
    self.inner.scan_into(range, out, deadline).await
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

impl KvStore for CountingKvStore {
  type Txn = CountingTxn;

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
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    if is_rule_scan(range) {
      self.cnt.rule_scans.set(self.cnt.rule_scans.get() + 1);
    }
    self.inner.scan(range, ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if is_rule_scan(range) {
      self.cnt.rule_scans.set(self.cnt.rule_scans.get() + 1);
    }
    self.inner.scan_into(range, ts, out, deadline).await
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
    Ok(CountingTxn {
      inner: self.inner.begin(deadline).await?,
      cnt: Rc::clone(&self.cnt),
    })
  }
}

impl CdcSource for CountingKvStore {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.cnt.poll_cdc.set(self.cnt.poll_cdc.get() + 1);
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

struct Harness {
  plane: TenantPlane<MemKvStore>,
  tid: TenantId,
  session: AuthSession,
  counting: CountingKvStore,
  addr: SocketAddr,
  host: String,
  ak: String,
  sk: Vec<u8>,
  stop: Shutdown,
  srv: hio::JoinHandle<()>,
}

impl Harness {
  async fn start(name: &str, slug: &str, secret: &[u8]) -> Self {
    Self::start_with(name, slug, secret, None).await
  }

  async fn start_with(
    name: &str,
    slug: &str,
    secret: &[u8],
    stale_limit: Option<Duration>,
  ) -> Self {
    let kv = MemKvStore::new();
    let counting = CountingKvStore::new(kv.clone());
    let obj = MemObjStore::new();
    let plane = TenantPlane::new(kv).expect("tenant plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let (tid, session, ak, sk) = setup_tenant_owner(&plane, name, slug, secret).await;
    let stop = Shutdown::new();
    let cfg = S3GatewayCfg {
      max_skew_secs: None,
      cleanup_sweep_interval: None,
      gate_stale_limit: stale_limit,
      ..S3GatewayCfg::default()
    };
    let bound = bind_s3_gateway(
      "127.0.0.1:0".parse().expect("listen addr"),
      counting.clone(),
      obj,
      cfg,
      stop.clone(),
    )
    .expect("bind gateway");
    let addr = bound.local_addr().expect("local addr");
    let host = format!("127.0.0.1:{}", addr.port());
    let srv = spawn_local(async move {
      let _ = bound.serve().await;
    });
    Self {
      plane,
      tid,
      session,
      counting,
      addr,
      host,
      ak,
      sk,
      stop,
      srv,
    }
  }

  async fn request(&self, method: &str, target: &str, body: &[u8]) -> HttpResp {
    send_signed(
      self.addr,
      &self.host,
      method,
      target,
      (&self.ak, &self.sk),
      &[],
      body,
    )
    .await
  }

  async fn mutate<F: FnOnce(&mut TenantMeta)>(&self, mutate: F) {
    self
      .plane
      .mutate_tenant(TenantId::ROOT, self.tid, mutate)
      .await
      .expect("mutate tenant");
  }

  async fn shutdown(self) {
    self.stop.trigger();
    let _ = self.srv.await;
    sleep(Duration::from_millis(10)).await;
  }
}

fn assert_s3_code(resp: &HttpResp, status: u16, code: &str) {
  let body = resp.body_str();
  assert_eq!(resp.status, status, "expected {status} {code}: {body}");
  assert!(body.contains(&format!("<Code>{code}</Code>")), "{body}");
}

#[hio::test]
async fn warm_signed_request_reuses_tenant_state_without_txn_reads() {
  let h = Harness::start_with(
    "pf207",
    "pf207",
    b"pf207-secret",
    Some(Duration::from_secs(60)),
  )
  .await;
  assert_eq!(h.request("PUT", "/pf207-bkt", b"").await.status, 200);
  assert_eq!(
    h.request("PUT", "/pf207-bkt/seed.txt", b"seed")
      .await
      .status,
    200
  );
  assert_eq!(
    h.request("GET", "/pf207-bkt/seed.txt", b"").await.body,
    b"seed"
  );

  h.counting.reset();
  let warm = h.request("GET", "/pf207-bkt/seed.txt", b"").await;
  assert_eq!(warm.status, 200, "{}", warm.body_str());
  assert_eq!(warm.body, b"seed");
  assert_eq!(
    h.counting.poll_cdc_calls(),
    0,
    "warm signed request must not poll CDC"
  );
  assert_eq!(
    h.counting.rule_scans(),
    0,
    "warm signed request must not rescan trigger rules"
  );
  assert_eq!(
    h.counting.tenant_txn_reads(),
    0,
    "warm signed request must not open tenant-state KV transactions"
  );
  h.shutdown().await;
}

#[hio::test]
async fn gate_suspension_and_credential_revocation_stay_live() {
  let h = Harness::start("pf207-revoke", "pf207r", b"pf207-revoke").await;
  assert_eq!(h.request("PUT", "/pf207r-bkt", b"").await.status, 200);
  assert_eq!(
    h.request("PUT", "/pf207r-bkt/seed.txt", b"seed")
      .await
      .status,
    200
  );
  assert_eq!(
    h.request("GET", "/pf207r-bkt/seed.txt", b"").await.status,
    200
  );
  h.mutate(|m| m.suspended = true).await;
  sleep(Duration::from_millis(STALE_WAIT_MS)).await;
  let blocked = h.request("GET", "/pf207r-bkt/seed.txt", b"").await;
  assert_s3_code(&blocked, 403, "AccessDenied");
  h.mutate(|m| m.suspended = false).await;
  sleep(Duration::from_millis(STALE_WAIT_MS)).await;
  assert_eq!(
    h.request("GET", "/pf207r-bkt/seed.txt", b"").await.status,
    200
  );

  assert!(
    revoke_s3_credential(&h.plane, &h.session, &h.ak)
      .await
      .expect("revoke credential")
  );
  let revoked = h.request("GET", "/pf207r-bkt/seed.txt", b"").await;
  assert_s3_code(&revoked, 403, "InvalidAccessKeyId");
  h.shutdown().await;
}
