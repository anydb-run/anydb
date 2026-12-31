//! Regression tests for UR7_21: a single authenticated S3 request must not pay
//! unconditional CDC gate syncs or duplicate tenant preparation in the same
//! request, while stale-window and post-stream gate refreshes keep tenant
//! suspension, engine masking and quota rejections immediate.

mod common;

use core::{cell::Cell, future::Future, net::SocketAddr, time::Duration};
use std::rc::Rc;

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_rel_sys::TriggerRuleRecord;
use anydb_s3_gateway::{S3GatewayCfg, S3Store, SigV4SignReq, bind_s3_gateway, presign_sigv4_query};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn,
  LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_rel::RelRow;
use anydb_spi_tenant::AuthSession;
use anydb_spi_type::{DeadlineMs, EngineId, EngineMask, Epoch, HlcTs, TenantId};
use anydb_tenant::{TenantMeta, TenantPlane};
use common::{HttpResp, read_http_resp, send_signed, setup_tenant_owner, write_all};
use hio::{current_net_core, spawn_local, tcp::TcpStream, time::sleep};

const STREAM_PAYLOAD_BYTE: usize = 1_100_000;
const STREAM_DELAY_MS: u64 = 70;
const MUTATE_DELAY_MS: u64 = 20;
const STALE_WAIT_MS: u64 = 60;

/// Returns whether `range` scans the primary row prefix of `TriggerRuleRecord`.
fn is_rule_row_scan(range: &KeyRange) -> bool {
  let start = range.start.as_slice();
  if start.first() != Some(&b's') {
    return false;
  }
  let Some(&shard_len) = start.get(1) else {
    return false;
  };
  let table_off = 2 + usize::from(shard_len);
  let Some(tail) = start.get(table_off..) else {
    return false;
  };
  let table_bytes = TriggerRuleRecord::TABLE.get().to_be_bytes();
  tail.starts_with(&table_bytes) && tail.get(table_bytes.len()) == Some(&b'r')
}

#[derive(Default)]
struct Counters {
  poll_cdc: Cell<usize>,
  kv_reads: Cell<usize>,
  rule_scans: Cell<usize>,
}
/// KV wrapper counting CDC polls, remote KV reads, and trigger-rule row scans.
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
  fn reset_counts(&self) {
    self.cnt.poll_cdc.set(0);
    self.cnt.kv_reads.set(0);
    self.cnt.rule_scans.set(0);
  }
  fn poll_cdc_calls(&self) -> usize {
    self.cnt.poll_cdc.get()
  }
  fn kv_reads(&self) -> usize {
    self.cnt.kv_reads.get()
  }
  fn rule_row_scans(&self) -> usize {
    self.cnt.rule_scans.get()
  }
  fn bump_read(&self) {
    self.cnt.kv_reads.set(self.cnt.kv_reads.get() + 1);
  }
}

/// Transaction wrapper counting remote KV reads and trigger-rule row scans.
struct CountingTxn {
  inner: MemKvTxn,
  cnt: Rc<Counters>,
}

impl CountingTxn {
  fn count_rule_scan(&self, range: &KeyRange) {
    self.cnt.kv_reads.set(self.cnt.kv_reads.get() + 1);
    if is_rule_row_scan(range) {
      self.cnt.rule_scans.set(self.cnt.rule_scans.get() + 1);
    }
  }
}

macro_rules! fwd_txn_reads {
  ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
    $(async fn $name(&self, $($arg: $ty),*) -> $ret {
      self.cnt.kv_reads.set(self.cnt.kv_reads.get() + 1);
      self.inner.$name($($arg),*).await
    })*
  };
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
  fwd_txn_reads! {
    get(k: &[u8], dl: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>>;
    batch_get(ks: &[&[u8]], dl: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>>;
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
    self.count_rule_scan(range);
    self.inner.scan(range, deadline).await
  }
  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.count_rule_scan(range);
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

macro_rules! forward_store {
  ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
    $(async fn $name(&self, $($arg: $ty),*) -> $ret {
      if stringify!($name) != "delete_range" {
        self.bump_read();
      }
      self.inner.$name($($arg),*).await
    })*
  };
}

impl KvStore for CountingKvStore {
  type Txn = CountingTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  forward_store! {
    get(k: &[u8], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>>;
    get_versioned(k: &[u8], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Option<VersionedVal>>;
    batch_get(ks: &[&[u8]], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>>;
    scan(r: &KeyRange, ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Vec<KvPair>>;
    delete_range(f: &[ShardFence], s: &[u8], e: &[u8], dl: Option<DeadlineMs>) -> KvResult<u64>;
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.bump_read();
    if is_rule_row_scan(range) {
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
/// Object store delaying every streaming put to outlive the 50ms CDC freshness window.
#[derive(Clone)]
struct SlowPutObjStore {
  inner: MemObjStore,
  delay_ms: Rc<Cell<u64>>,
  stream_entered: Rc<Cell<bool>>,
}

impl SlowPutObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      delay_ms: Rc::new(Cell::new(0)),
      stream_entered: Rc::new(Cell::new(false)),
    }
  }
  fn set_delay_ms(&self, delay_ms: u64) {
    self.delay_ms.set(delay_ms);
  }
  fn reset_stream_entered(&self) {
    self.stream_entered.set(false);
  }
  fn stream_entered(&self) -> bool {
    self.stream_entered.get()
  }
}

macro_rules! fwd_obj {
  ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
    $(async fn $name(&self, $($arg: $ty),*) -> $ret { self.inner.$name($($arg),*).await })*
  };
}
impl ObjStore for SlowPutObjStore {
  fwd_obj! {
    put(key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta>;
    get(key: &ObjKey) -> ObjResult<ObjData>;
    range_read(key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>>;
    head(key: &ObjKey) -> ObjResult<ObjMeta>;
    delete(key: &ObjKey, cond: DeleteCond) -> ObjResult<bool>;
    list_page(req: &ListPageReq) -> ObjResult<ListPage>;
    fence_epoch(scope: &str, epoch: Epoch) -> ObjResult<Epoch>;
  }
}
impl ObjStreamStore for SlowPutObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.stream_entered.set(true);
    let delay_ms = self.delay_ms.get();
    if delay_ms > 0 {
      sleep(Duration::from_millis(delay_ms)).await;
    }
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

/// One gateway instance plus its control-plane fixtures and probe wrappers.
struct Harness {
  plane: TenantPlane<MemKvStore>,
  tid: TenantId,
  session: AuthSession,
  counting: CountingKvStore,
  obj: SlowPutObjStore,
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
    let obj = SlowPutObjStore::new();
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
      obj.clone(),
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
      obj,
      addr,
      host,
      ak,
      sk,
      stop,
      srv,
    }
  }

  fn creds(&self) -> (&str, &[u8]) {
    (&self.ak, self.sk.as_slice())
  }

  async fn request(&self, method: &str, target: &str, body: &[u8]) -> HttpResp {
    send_signed(
      self.addr,
      &self.host,
      method,
      target,
      self.creds(),
      &[],
      body,
    )
    .await
  }

  async fn create_bucket(&self, bucket: &str) {
    let resp = self.request("PUT", &format!("/{bucket}"), b"").await;
    assert_eq!(
      resp.status,
      200,
      "create bucket {bucket}: {}",
      resp.body_str()
    );
  }

  async fn put_object(&self, bucket: &str, key: &str, body: &[u8]) -> HttpResp {
    self.request("PUT", &format!("/{bucket}/{key}"), body).await
  }

  async fn get_object(&self, bucket: &str, key: &str) -> HttpResp {
    self.request("GET", &format!("/{bucket}/{key}"), b"").await
  }

  async fn put_bucket_quota(&self, bucket: &str, max_bytes: u64, max_objs: u64) {
    let xml = format!(
      "<?xml version=\"1.0\" encoding=\"UTF-8\"?><QuotaConfiguration><MaxLogicalBytes>{max_bytes}</MaxLogicalBytes><MaxObjectCount>{max_objs}</MaxObjectCount></QuotaConfiguration>"
    );
    let resp = self
      .request("PUT", &format!("/{bucket}?quota"), xml.as_bytes())
      .await;
    assert_eq!(resp.status, 200, "put quota: {}", resp.body_str());
  }

  async fn mutate<F: FnOnce(&mut TenantMeta)>(&self, mutate: F) {
    self
      .plane
      .mutate_tenant(TenantId::ROOT, self.tid, mutate)
      .await
      .expect("mutate tenant");
  }
  async fn blob_count(&self) -> usize {
    self
      .obj
      .list_page(&ListPageReq::prefix("", 512))
      .await
      .expect("list obj")
      .item_li
      .len()
  }
  async fn shutdown(self) {
    self.obj.set_delay_ms(0);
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

fn spawn_signed_put(
  h: &Harness,
  bucket: &str,
  key: &str,
  body: Vec<u8>,
) -> hio::JoinHandle<HttpResp> {
  let (addr, host, path, ak, sk) = (
    h.addr,
    h.host.clone(),
    format!("/{bucket}/{key}"),
    h.ak.clone(),
    h.sk.clone(),
  );
  spawn_local(async move { send_signed(addr, &host, "PUT", &path, (&ak, &sk), &[], &body).await })
}

fn spawn_chunked_presigned_put(
  h: &Harness,
  bucket: &str,
  key: &str,
  payload: Vec<u8>,
) -> hio::JoinHandle<HttpResp> {
  let (addr, host, path) = (h.addr, h.host.clone(), format!("/{bucket}/{key}"));
  let query = presign_sigv4_query(
    &SigV4SignReq {
      method: "PUT",
      host: &h.host,
      path: &path,
      raw_query: "",
      access_key: &h.ak,
      secret: &h.sk,
      region: "us-east-1",
      body: b"",
    },
    900,
  )
  .expect("presign put");
  spawn_local(async move {
    let mut stream = TcpStream::connect(current_net_core(), addr)
      .await
      .expect("connect chunked put");
    let head = format!(
      "PUT {path}?{query} HTTP/1.1\r\nHost: {host}\r\nTransfer-Encoding: chunked\r\nx-amz-content-sha256: UNSIGNED-PAYLOAD\r\nConnection: close\r\n\r\n"
    );
    let frame = format!("{:x}\r\n", payload.len());
    write_all(&mut stream, head.as_bytes()).await;
    write_all(&mut stream, frame.as_bytes()).await;
    write_all(&mut stream, &payload).await;
    write_all(&mut stream, b"\r\n0\r\n\r\n").await;
    let resp = read_http_resp(&mut stream, false).await;
    let _ = stream.close().await;
    resp
  })
}

#[hio::test]
async fn steady_state_get_skips_cdc_sync_and_duplicate_prepare() {
  let h = Harness::start_with(
    "ur721-steady",
    "ur721s",
    b"ur721-secret",
    Some(Duration::from_secs(60)),
  )
  .await;
  h.create_bucket("steady-bkt").await;
  assert_eq!(
    h.put_object("steady-bkt", "seed.txt", b"seed").await.status,
    200
  );
  // Warm the per-core gate and credential caches before measuring one steady-state GET.
  assert_eq!(h.get_object("steady-bkt", "seed.txt").await.status, 200);
  h.counting.reset_counts();
  let resp = h.get_object("steady-bkt", "seed.txt").await;
  assert_eq!(resp.status, 200, "{}", resp.body_str());
  assert_eq!(resp.body, b"seed");
  assert_eq!(
    h.counting.poll_cdc_calls(),
    0,
    "fresh steady-state GET must not poll CDC"
  );
  assert_eq!(
    h.counting.rule_row_scans(),
    0,
    "warm auth must reuse cached tenant and rule state"
  );
  assert!(
    h.counting.kv_reads() > 0,
    "request still resolves credential and metadata"
  );
  h.shutdown().await;
}

#[hio::test]
async fn stale_window_get_syncs_gate_once() {
  let h = Harness::start("ur721-stale", "ur721t", b"ur721-stale").await;
  h.create_bucket("stale-bkt").await;
  assert_eq!(
    h.put_object("stale-bkt", "seed.txt", b"seed").await.status,
    200
  );
  sleep(Duration::from_millis(STALE_WAIT_MS)).await; // drain initial cross-tenant CDC rows
  assert_eq!(h.get_object("stale-bkt", "seed.txt").await.status, 200);
  h.counting.reset_counts();
  sleep(Duration::from_millis(STALE_WAIT_MS)).await;
  let resp = h.get_object("stale-bkt", "seed.txt").await;
  assert_eq!(resp.status, 200, "{}", resp.body_str());
  assert_eq!(
    h.counting.poll_cdc_calls(),
    1,
    "one stale-window GET syncs the gate once"
  );
  assert!(
    h.counting.rule_row_scans() <= 1,
    "stale gate sync must reuse prepared tenant state"
  );
  assert!(h.counting.kv_reads() > 0);
  h.shutdown().await;
}

#[hio::test]
async fn steady_state_put_skips_cdc_sync_and_duplicate_prepare() {
  let h = Harness::start_with(
    "ur721-put",
    "ur721p",
    b"ur721-put",
    Some(Duration::from_secs(60)),
  )
  .await;
  h.create_bucket("put-bkt").await;
  assert_eq!(
    h.put_object("put-bkt", "warm.txt", b"warm").await.status,
    200
  );
  h.counting.reset_counts();
  let resp = h.put_object("put-bkt", "small.txt", b"small-body").await;
  assert_eq!(resp.status, 200, "{}", resp.body_str());
  assert_eq!(
    h.counting.poll_cdc_calls(),
    0,
    "fresh steady-state PUT must not poll CDC"
  );
  assert_eq!(
    h.counting.rule_row_scans(),
    0,
    "warm auth and post-write refresh both reuse prepared state"
  );
  h.shutdown().await;
}

#[hio::test]
async fn cold_head_bucket_lazy_loads_then_reuses_tenant_state() {
  let h = Harness::start("ur721-cold", "ur721c", b"ur721-cold").await;
  h.create_bucket("cold-bkt").await;
  h.counting.reset_counts();
  // A fresh store owns a cold per-core plane; head_bucket bypasses SigV4 entirely.
  let store = S3Store::new(h.counting.clone(), h.obj.clone()).expect("cold store");
  assert!(
    store.head_bucket(&h.session, "cold-bkt").await.is_ok(),
    "cold head_bucket must lazy-load tenant state"
  );
  let cold_reads = h.counting.kv_reads();
  assert_eq!(
    h.counting.rule_row_scans(),
    2,
    "cache miss must lazy-load [ROOT, tenant] rules once"
  );
  assert_eq!(
    h.counting.poll_cdc_calls(),
    0,
    "fresh cold plane stays inside the CDC window"
  );
  h.counting.reset_counts();
  assert!(
    store.head_bucket(&h.session, "cold-bkt").await.is_ok(),
    "warm head_bucket must reuse the cached gate"
  );
  let warm_reads = h.counting.kv_reads();
  assert_eq!(
    h.counting.poll_cdc_calls(),
    0,
    "cached gate must not poll CDC"
  );
  assert_eq!(
    h.counting.rule_row_scans(),
    0,
    "cached gate rescans nothing"
  );
  assert!(
    warm_reads < cold_reads,
    "cache hit must issue fewer remote KV reads than miss: warm={warm_reads}, cold={cold_reads}"
  );
  h.shutdown().await;
}

#[hio::test]
async fn tenant_gate_mutations_reject_and_recover_after_stale_window() {
  let h = Harness::start("ur721-gate", "ur721g", b"ur721-gate").await;
  h.create_bucket("gate-bkt").await;
  assert_eq!(
    h.put_object("gate-bkt", "seed.txt", b"seed").await.status,
    200
  );
  assert_eq!(h.get_object("gate-bkt", "seed.txt").await.status, 200);

  // Suspension rejects reads and writes once the staleness window elapses.
  h.mutate(|m| m.suspended = true).await;
  sleep(Duration::from_millis(STALE_WAIT_MS)).await;
  h.counting.reset_counts();
  let blocked_get = h.get_object("gate-bkt", "seed.txt").await;
  assert_s3_code(&blocked_get, 403, "AccessDenied");
  assert_eq!(
    h.counting.poll_cdc_calls(),
    1,
    "stale suspended GET syncs the gate once"
  );
  let blocked_put = h.put_object("gate-bkt", "blocked.txt", b"x").await;
  assert_s3_code(&blocked_put, 403, "AccessDenied");
  h.mutate(|m| m.suspended = false).await;
  sleep(Duration::from_millis(STALE_WAIT_MS)).await;
  assert_eq!(h.get_object("gate-bkt", "seed.txt").await.status, 200);

  // Disabling the S3 engine bit rejects the same way and restores cleanly.
  h.mutate(|m| m.engine_mask &= !EngineMask::one(EngineId::S3).expect("s3 bit").raw())
    .await;
  sleep(Duration::from_millis(STALE_WAIT_MS)).await;
  let masked_get = h.get_object("gate-bkt", "seed.txt").await;
  assert_s3_code(&masked_get, 403, "AccessDenied");
  let masked_put = h.put_object("gate-bkt", "masked.txt", b"y").await;
  assert_s3_code(&masked_put, 403, "AccessDenied");
  h.mutate(|m| m.engine_mask = EngineMask::ALL.raw()).await;
  sleep(Duration::from_millis(STALE_WAIT_MS)).await;
  assert_eq!(h.get_object("gate-bkt", "seed.txt").await.status, 200);

  // Tenant quota exhaustion rejects writes with 507 and reads with 403.
  h.mutate(|m| m.quota_exceeded = true).await;
  sleep(Duration::from_millis(STALE_WAIT_MS)).await;
  let quota_put = h.put_object("gate-bkt", "quota.txt", b"z").await;
  assert_s3_code(&quota_put, 507, "QuotaExceeded");
  let quota_get = h.get_object("gate-bkt", "seed.txt").await;
  assert_s3_code(&quota_get, 403, "AccessDenied");
  h.mutate(|m| m.quota_exceeded = false).await;
  sleep(Duration::from_millis(STALE_WAIT_MS)).await;
  assert_eq!(h.get_object("gate-bkt", "seed.txt").await.status, 200);
  assert_eq!(
    h.put_object("gate-bkt", "quota.txt", b"z").await.status,
    200
  );
  h.shutdown().await;
}

#[hio::test]
async fn long_streaming_put_publishes_after_post_stream_refresh() {
  let h = Harness::start("ur721-long", "ur721l", b"ur721-long").await;
  h.create_bucket("long-bkt").await;
  h.put_bucket_quota("long-bkt", 3_000_000, 8).await;
  h.counting.reset_counts();
  h.obj.reset_stream_entered();
  h.obj.set_delay_ms(STREAM_DELAY_MS);
  let body = vec![b'A'; STREAM_PAYLOAD_BYTE];
  let cl_resp = h.put_object("long-bkt", "cl.bin", &body).await;
  h.obj.set_delay_ms(0);
  assert_eq!(cl_resp.status, 200, "{}", cl_resp.body_str());
  assert!(h.obj.stream_entered(), "Content-Length put must stream");
  assert!(
    h.counting.poll_cdc_calls() >= 1,
    "post-stream refresh syncs the gate that outlived the freshness window"
  );

  h.counting.reset_counts();
  h.obj.reset_stream_entered();
  h.obj.set_delay_ms(STREAM_DELAY_MS);
  let chunked_body = vec![b'B'; STREAM_PAYLOAD_BYTE];
  let task = spawn_chunked_presigned_put(&h, "long-bkt", "chunked.bin", chunked_body.clone());
  let chunked_resp = task.await.expect("chunked put task");
  h.obj.set_delay_ms(0);
  assert_eq!(chunked_resp.status, 200, "{}", chunked_resp.body_str());
  assert!(h.obj.stream_entered(), "unknown-length put must stream");
  assert!(
    h.counting.poll_cdc_calls() >= 1,
    "post-stream quota refresh syncs the stale gate"
  );
  let chunked_get = h.get_object("long-bkt", "chunked.bin").await;
  assert_eq!(chunked_get.status, 200, "{}", chunked_get.body_str());
  assert_eq!(chunked_get.body, chunked_body);
  h.shutdown().await;
}

async fn check_mid_stream_quota_reject(h: &Harness, client: hio::JoinHandle<HttpResp>) {
  let resp = client.await.expect("put task");
  h.obj.set_delay_ms(0);
  assert!(h.obj.stream_entered(), "long put must reach put_stream");
  assert!(h.counting.poll_cdc_calls() >= 1);
  assert_s3_code(&resp, 507, "QuotaExceeded");
  assert_eq!(
    h.blob_count().await,
    0,
    "rejected put leaves no orphan blob"
  );
}

#[hio::test]
async fn long_streaming_put_rejects_quota_exceeded_mutated_mid_stream() {
  let h = Harness::start("ur721-midq", "ur721mq", b"ur721-midq").await;
  h.create_bucket("midq-bkt").await;

  // Content-Length path without bucket quota: post-stream refresh reads the mutated gate.
  h.counting.reset_counts();
  h.obj.reset_stream_entered();
  h.obj.set_delay_ms(STREAM_DELAY_MS);
  let client = spawn_signed_put(&h, "midq-bkt", "cl.bin", vec![b'C'; STREAM_PAYLOAD_BYTE]);
  sleep(Duration::from_millis(MUTATE_DELAY_MS)).await;
  h.mutate(|m| m.quota_exceeded = true).await;
  check_mid_stream_quota_reject(&h, client).await;
  h.mutate(|m| m.quota_exceeded = false).await;
  sleep(Duration::from_millis(STALE_WAIT_MS)).await;
  assert_eq!(h.get_object("midq-bkt", "cl.bin").await.status, 404);

  // Unknown-length presigned chunked path: tenant flag and shrunk bucket quota both reject.
  h.put_bucket_quota("midq-bkt", 2_000_000, 8).await;
  h.counting.reset_counts();
  h.obj.reset_stream_entered();
  h.obj.set_delay_ms(STREAM_DELAY_MS);
  let payload = vec![b'D'; STREAM_PAYLOAD_BYTE];
  let client = spawn_chunked_presigned_put(&h, "midq-bkt", "chunked.bin", payload.clone());
  sleep(Duration::from_millis(MUTATE_DELAY_MS)).await;
  h.mutate(|m| m.quota_exceeded = true).await;
  check_mid_stream_quota_reject(&h, client).await;
  h.mutate(|m| m.quota_exceeded = false).await;
  sleep(Duration::from_millis(STALE_WAIT_MS)).await;
  assert_eq!(h.get_object("midq-bkt", "chunked.bin").await.status, 404);

  h.counting.reset_counts();
  h.obj.reset_stream_entered();
  h.obj.set_delay_ms(STREAM_DELAY_MS);
  let client = spawn_chunked_presigned_put(&h, "midq-bkt", "chunked-bktq.bin", payload);
  sleep(Duration::from_millis(MUTATE_DELAY_MS)).await;
  h.put_bucket_quota("midq-bkt", 16, 8).await;
  check_mid_stream_quota_reject(&h, client).await;
  assert_eq!(
    h.get_object("midq-bkt", "chunked-bktq.bin").await.status,
    404
  );
  h.shutdown().await;
}
