//! Probe KV store, keep-alive HTTP client, and paused `Expect: 100-continue` helpers for ST1_20.

use std::{
  cell::{Cell, RefCell},
  net::SocketAddr,
  rc::Rc,
  str::from_utf8,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::key::OBJ_PREFIX;
use anydb_rel_sys::OutboxEntry;
use anydb_s3_gateway::{
  S3GatewayCfg, SigV4SignReq, bind_s3_gateway,
  checksum::SseKeyProvider,
  meta::{OBJ_EXTRA_META, OBJ_VERSION_META},
  provision_s3_credential, sign_sigv4_headers,
  sigv4::sha256_hex,
};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{RelRow, RowKeyAad, SpiRowCodec};
use anydb_spi_tenant::{AuthSession, CapMask, TriggerCtx, sys_table_id};
use anydb_spi_type::{
  DeadlineMs, EngineId, EngineMask, Epoch, HlcTs, KeyspaceId, PrincipalId, RowScratch, TenantId,
};
use anydb_tenant::TenantPlane;
use aws_sigv4::{SignReq, sign_headers};
use hio::{
  current_net_core, spawn_local,
  tcp::TcpStream,
  time::{set_wall_clock_us, try_wall_clock_ms},
};
use hio_trait::AsyncReadRent;

use crate::common::{HttpResp, read_http_resp, send_signed, write_all};

const GLOBAL_ALLOC_TABLE: u16 = 250;

/// One-shot KV commit fault injected by ST1_20 tests.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KvFault {
  /// Commit succeeds after writing object metadata rows, then reports a lost reply.
  LostExtra,
  /// Transaction rolls back and reports a retryable conflict.
  ConflictOnce,
}

/// KV wrapper that counts `global_alloc` table traffic and injects one-shot commit faults.
#[derive(Clone)]
pub struct ProbeKvStore {
  inner: MemKvStore,
  alloc_ops: Rc<Cell<usize>>,
  fault: Rc<RefCell<Option<KvFault>>>,
}

impl ProbeKvStore {
  /// Wraps `inner` with fresh counters and no armed fault.
  pub fn new(inner: MemKvStore) -> Self {
    Self {
      inner,
      alloc_ops: Rc::new(Cell::new(0)),
      fault: Rc::new(RefCell::new(None)),
    }
  }

  /// Returns the underlying store shared with the tenant plane.
  pub fn inner(&self) -> &MemKvStore {
    &self.inner
  }

  /// Arms a one-shot commit fault for the next object metadata transaction.
  pub fn inject_fault(&self, fault: KvFault) {
    *self.fault.borrow_mut() = Some(fault);
  }

  /// Returns whether an armed fault is still pending.
  pub fn fault_pending(&self) -> bool {
    self.fault.borrow().is_some()
  }

  /// Returns the observed `global_alloc` table read/write operation count.
  pub fn global_alloc_ops(&self) -> usize {
    self.alloc_ops.get()
  }
}

fn is_global_alloc_key(key: &[u8]) -> bool {
  key.get(..2) == Some(&[b's', 8][..])
    && key.get(10..12) == Some(&GLOBAL_ALLOC_TABLE.to_be_bytes()[..])
}

fn note_key_alloc(alloc_ops: &Cell<usize>, key: &[u8]) {
  if is_global_alloc_key(key) {
    alloc_ops.set(alloc_ops.get().saturating_add(1));
  }
}

fn is_object_meta_key(key: &[u8]) -> bool {
  key.len() >= 2 && key[0] == OBJ_PREFIX && (key[1] == OBJ_EXTRA_META || key[1] == OBJ_VERSION_META)
}

/// Transaction wrapper used by [`ProbeKvStore`].
pub struct ProbeTxn {
  inner: MemKvTxn,
  alloc_ops: Rc<Cell<usize>>,
  fault: Rc<RefCell<Option<KvFault>>>,
  object_meta_write: bool,
}

impl KvTxn for ProbeTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    note_key_alloc(&self.alloc_ops, key);
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    key_li
      .iter()
      .for_each(|key| note_key_alloc(&self.alloc_ops, key));
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    note_key_alloc(&self.alloc_ops, &range.start);
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    note_key_alloc(&self.alloc_ops, &range.start);
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    note_key_alloc(&self.alloc_ops, &key);
    self.object_meta_write |= is_object_meta_key(&key);
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    note_key_alloc(&self.alloc_ops, &key);
    self.object_meta_write |= is_object_meta_key(&key);
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    note_key_alloc(&self.alloc_ops, &key);
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    note_key_alloc(&self.alloc_ops, &key);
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
    let fault = self
      .object_meta_write
      .then(|| self.fault.borrow_mut().take())
      .flatten();
    match fault {
      Some(KvFault::LostExtra) => match self.inner.commit(fence_li, deadline).await {
        Ok(_) => Err(KvErr::Undetermined),
        Err(err) => Err(err),
      },
      Some(KvFault::ConflictOnce) => {
        self.inner.rollback().await?;
        Err(KvErr::Conflict)
      }
      None => self.inner.commit(fence_li, deadline).await,
    }
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for ProbeKvStore {
  type Txn = ProbeTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    note_key_alloc(&self.alloc_ops, key);
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    note_key_alloc(&self.alloc_ops, key);
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    key_li
      .iter()
      .for_each(|key| note_key_alloc(&self.alloc_ops, key));
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    note_key_alloc(&self.alloc_ops, &range.start);
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    note_key_alloc(&self.alloc_ops, &range.start);
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    item_li
      .iter()
      .for_each(|item| note_key_alloc(&self.alloc_ops, &item.key));
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    note_key_alloc(&self.alloc_ops, start);
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(ProbeTxn {
      inner: self.inner.begin(deadline).await?,
      alloc_ops: Rc::clone(&self.alloc_ops),
      fault: Rc::clone(&self.fault),
      object_meta_write: false,
    })
  }
}

impl CdcSource for ProbeKvStore {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

/// Tenant credentials created for a probe-backed gateway test.
pub struct TenantCreds {
  /// Created tenant identifier.
  pub tid: TenantId,
  /// SigV4 access key identifier.
  pub ak: String,
  /// SigV4 secret key bytes.
  pub sk: Vec<u8>,
}

impl TenantCreds {
  /// Returns `(access_key, secret)` for signed S3 requests.
  pub fn creds(&self) -> (&str, &[u8]) {
    (&self.ak, self.sk.as_slice())
  }
}

/// Bootstraps one tenant owner and S3 credential on `kv`.
pub async fn setup_tenant(kv: ProbeKvStore, name: &str, secret: &[u8]) -> TenantCreds {
  let plane = TenantPlane::new(kv).expect("tenant plane");
  plane
    .bootstrap_root(EngineMask::ALL)
    .await
    .expect("bootstrap root");
  let meta = plane
    .create_tenant(TenantId::ROOT, TenantId::ROOT, name, Some(name))
    .await
    .expect("create tenant");
  let tid = TenantId::new(meta.tenant_id).expect("tenant id");
  let admin = AuthSession {
    tenant_id: tid,
    principal_id: PrincipalId::new(1).expect("principal id 1"),
    engine_id: EngineId::S3,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  };
  let principal = plane
    .create_principal(&admin, &format!("{name}-owner"), CapMask::ALL)
    .await
    .expect("create principal");
  let (ak, _) = provision_s3_credential(&plane, &admin, principal.principal_id, secret)
    .await
    .expect("provision s3 credential");
  TenantCreds {
    tid,
    ak,
    sk: secret.to_vec(),
  }
}

/// Running gateway endpoint and its shutdown handle.
pub struct ServerHandle {
  /// Gateway listen address.
  pub addr: SocketAddr,
  /// HTTP `Host` header value for signed requests.
  pub host: String,
  /// Graceful shutdown trigger.
  pub stop: Shutdown,
  /// Serving task handle.
  pub srv: hio::JoinHandle<()>,
}

impl ServerHandle {
  /// Stops the gateway and waits for its draining task.
  pub async fn stop(self) {
    self.stop.trigger();
    let _ = self.srv.await;
  }
}

/// Starts one gateway instance over `kv` and `obj`.
pub async fn start_server(
  kv: ProbeKvStore,
  obj: MemObjStore,
  sse: Option<SseKeyProvider>,
) -> ServerHandle {
  let stop = Shutdown::new();
  let cfg = S3GatewayCfg {
    base_domain: None,
    cleanup_sweep_interval: None,
    max_skew_secs: None,
    sse_key_provider: sse,
    ..S3GatewayCfg::default()
  };
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse::<SocketAddr>().expect("addr"),
    kv,
    obj,
    cfg,
    stop.clone(),
  )
  .expect("bind gateway");
  let addr = bound.local_addr().expect("local addr");
  let host = addr.to_string();
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  ServerHandle {
    addr,
    host,
    stop,
    srv,
  }
}

/// Complete gateway harness with probe KV store and authenticated tenant owner.
pub struct Harness {
  /// Probe KV store shared with the gateway.
  pub kv: ProbeKvStore,
  /// Tenant owner identities used for signed requests and outbox scans.
  pub cred: TenantCreds,
  /// Gateway endpoint handle.
  pub server: ServerHandle,
}

impl Harness {
  /// Bootstraps a tenant and starts a fresh gateway.
  pub async fn start(name: &str, secret: &[u8], sse: Option<SseKeyProvider>) -> Self {
    let kv = ProbeKvStore::new(MemKvStore::new());
    let obj = MemObjStore::new();
    let cred = setup_tenant(kv.clone(), name, secret).await;
    let server = start_server(kv.clone(), obj, sse).await;
    Self { kv, cred, server }
  }

  /// Returns `(access_key, secret)` for signed S3 requests.
  pub fn creds(&self) -> (&str, &[u8]) {
    self.cred.creds()
  }

  /// Sends one signed request with no extra headers.
  pub async fn call(&self, method: &str, target: &str, body: &[u8]) -> HttpResp {
    self.call_h(method, target, &[], body).await
  }

  /// Sends one signed request with extra headers.
  pub async fn call_h(
    &self,
    method: &str,
    target: &str,
    extra: &[(&str, &str)],
    body: &[u8],
  ) -> HttpResp {
    send_signed(
      self.server.addr,
      &self.server.host,
      method,
      target,
      self.creds(),
      extra,
      body,
    )
    .await
  }

  /// Creates a bucket and asserts `200 OK`.
  pub async fn make_bucket(&self, bucket: &str) {
    let target = format!("/{bucket}");
    expect_status(&self.call("PUT", &target, b"").await, 200, "create bucket");
  }

  /// Sets bucket versioning to `status` and asserts `200 OK`.
  pub async fn set_versioning(&self, bucket: &str, status: &str) {
    let body =
      format!("<VersioningConfiguration><Status>{status}</Status></VersioningConfiguration>");
    let target = format!("/{bucket}?versioning");
    let resp = self.call("PUT", &target, body.as_bytes()).await;
    expect_status(&resp, 200, "set versioning");
  }

  /// Enables PUT and DELETE bucket notifications to local outbox targets.
  pub async fn enable_notifications(&self, bucket: &str) {
    let xml = "<NotificationConfiguration>\
      <CloudFunctionConfiguration><Id>p</Id><Event>s3:ObjectCreated:Put</Event>\
      <CloudFunction>/ops/p</CloudFunction></CloudFunctionConfiguration>\
      <CloudFunctionConfiguration><Id>d</Id><Event>s3:ObjectRemoved:Delete</Event>\
      <CloudFunction>/ops/d</CloudFunction></CloudFunctionConfiguration>\
      </NotificationConfiguration>";
    let target = format!("/{bucket}?notification");
    let resp = self.call("PUT", &target, xml.as_bytes()).await;
    expect_status(&resp, 200, "set notification");
  }

  /// Stops the gateway and waits for drain completion.
  pub async fn stop(self) {
    self.server.stop().await;
  }
}

// Tracks the pinned epoch base ms and the highest wall clock ms observed inside it.
thread_local! {
  static PIN_WINDOW: Cell<(u64, u64)> = const { Cell::new((0, 0)) };
}

/// Pins the hio executor wall clock to `ms` milliseconds.
pub fn pin_ms(ms: u64) {
  let cur = try_wall_clock_ms().unwrap_or(ms);
  PIN_WINDOW.with(|win| {
    let (base, max_end) = win.get();
    let hi = if base == ms { max_end.max(cur) } else { ms };
    win.set((ms, hi));
  });
  set_wall_clock_us(ms.saturating_mul(1_000));
}

/// Asserts an HTTP status with response context on failure.
pub fn expect_status(resp: &HttpResp, status: u16, label: &str) {
  let ctx = format!("{label}: status={} body={}", resp.status, resp.body_str());
  assert_eq!(resp.status, status, "{ctx}");
}

/// Extracts the mandatory `x-amz-version-id` response header.
pub fn vid(resp: &HttpResp) -> String {
  let body = resp.body_str();
  let ctx = format!(
    "missing x-amz-version-id: status={} body={body}",
    resp.status
  );
  resp.header("x-amz-version-id").expect(&ctx).to_owned()
}

/// Parses the `hlc_ms` timestamp prefix out of a `v{ms:016x}{logical}{seq}` version id.
pub fn parse_vid_ms(version_id: &str) -> u64 {
  let bytes = version_id.as_bytes();
  assert_eq!(bytes.len(), 41, "version id {version_id} must be 41 bytes");
  assert_eq!(bytes[0], b'v', "version id {version_id} must start with v");
  assert!(
    bytes[1..]
      .iter()
      .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
    "version id {version_id} must be lowercase hex"
  );
  u64::from_str_radix(&version_id[1..17], 16).expect("version id ms prefix")
}

/// Asserts the version id timestamp lies inside the pinned `[ms, hi]` window.
pub fn assert_vid_ms(version_id: &str, ms: u64) {
  let vid_ms = parse_vid_ms(version_id);
  let cur = try_wall_clock_ms().unwrap_or(ms);
  let hi = PIN_WINDOW.with(|win| {
    let (base, max_end) = win.get();
    assert_eq!(base, ms, "no pinned clock window for {ms}");
    let hi = max_end.max(cur);
    win.set((base, hi));
    hi
  });
  assert!(
    hi.saturating_sub(ms) < 10_000,
    "pinned wall clock fell back to host time: base={ms} hi={hi}"
  );
  assert!(
    vid_ms >= ms && vid_ms <= hi,
    "version id {version_id} ms {vid_ms} outside pinned window [{ms}, {hi}]"
  );
}

/// Sends one signed request without extra headers.
pub async fn req(
  addr: SocketAddr,
  host: &str,
  method: &str,
  target: &str,
  creds: (&str, &[u8]),
  body: &[u8],
) -> HttpResp {
  send_signed(addr, host, method, target, creds, &[], body).await
}

/// Scans all outbox rows of `tid` and returns `(source_path, event_kind, inline_payload)`.
pub async fn outbox_payloads(kv: &MemKvStore, tid: TenantId) -> Vec<(String, String, Vec<u8>)> {
  let mut prefix = vec![b's', 8];
  prefix.extend_from_slice(&tid.get().to_be_bytes());
  prefix.extend_from_slice(&sys_table_id::OUTBOX.get().to_be_bytes());
  let end = ordkey::prefix_end(&prefix).expect("outbox prefix end");
  let pairs = kv
    .scan(&KeyRange::forward(prefix, end, 512), None, None)
    .await
    .expect("scan outbox");
  let mut scratch = RowScratch::new();
  let mut out = Vec::new();
  for pair in pairs {
    let aad = RowKeyAad::new(KeyspaceId::default(), &pair.key);
    if let Ok(decoded) = SpiRowCodec.decode_row_with_aad(&[], &pair.val, &[], &mut scratch, aad)
      && let Ok(entry) = OutboxEntry::decode(&decoded)
      && let Ok(env) = entry.decode_envelope()
    {
      out.push((env.source_path, env.event_kind, env.inline_payload));
    }
  }
  out
}

fn now_secs_test() -> i64 {
  let secs = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |dur| dur.as_secs());
  i64::try_from(secs).unwrap_or_default()
}

async fn read_continue(stream: &mut TcpStream) -> HttpResp {
  let mut raw = Vec::new();
  loop {
    if let Some(hdr_end) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
      let head = from_utf8(&raw[..hdr_end]).expect("utf8 head");
      let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|raw| raw.parse::<u16>().ok())
        .expect("HTTP status code");
      let mut headers = Vec::new();
      for line in head.split("\r\n").skip(1) {
        if let Some((k, v)) = line.split_once(':') {
          headers.push((k.trim().to_owned(), v.trim().to_owned()));
        }
      }
      return HttpResp {
        status,
        headers,
        body: Vec::new(),
      };
    }
    let (res, buf) = stream.read(vec![0u8; 1024]).await;
    let n = res.expect("tcp read");
    assert!(n > 0, "unexpected EOF waiting for 100 Continue");
    raw.extend_from_slice(&buf[..n]);
  }
}

/// Keep-alive HTTP/1.1 client that reuses one TCP connection.
pub struct KeepAlive {
  stream: TcpStream,
  host: String,
  ak: String,
  sk: Vec<u8>,
}

impl KeepAlive {
  /// Connects a persistent client to the gateway.
  pub async fn connect(addr: SocketAddr, host: &str, creds: (&str, &[u8])) -> Self {
    let stream = TcpStream::connect(current_net_core(), addr)
      .await
      .expect("tcp connect keepalive");
    Self {
      stream,
      host: host.to_owned(),
      ak: creds.0.to_owned(),
      sk: creds.1.to_vec(),
    }
  }

  /// Sends one signed keep-alive request and reads its complete response.
  pub async fn request(
    &mut self,
    method: &str,
    target: &str,
    extra: &[(&str, &str)],
    body: &[u8],
  ) -> HttpResp {
    let (path, raw_query) = target.split_once('?').unwrap_or((target, ""));
    let (auth, amz_date, payload_hash) = sign_sigv4_headers(&SigV4SignReq {
      method,
      host: &self.host,
      path,
      raw_query,
      access_key: &self.ak,
      secret: &self.sk,
      region: "us-east-1",
      body,
    })
    .expect("sign sigv4");
    let mut head = format!(
      "{method} {target} HTTP/1.1\r\nHost: {}\r\nAuthorization: {auth}\r\nx-amz-date: {amz_date}\r\nx-amz-content-sha256: {payload_hash}\r\nContent-Length: {}\r\nConnection: keep-alive\r\n",
      self.host,
      body.len()
    );
    for (k, v) in extra {
      head.push_str(&format!("{k}: {v}\r\n"));
    }
    head.push_str("\r\n");
    let mut wire = head.into_bytes();
    wire.extend_from_slice(body);
    write_all(&mut self.stream, &wire).await;
    read_http_resp(&mut self.stream, method == "HEAD").await
  }

  /// Closes the persistent connection.
  pub async fn close(self) {
    let _ = self.stream.close().await;
  }
}

/// Paused `Expect: 100-continue` upload waiting to send its body.
pub struct ExpectUpload {
  stream: TcpStream,
  body: Vec<u8>,
}

/// Sends the signed request head for `target`, waits for `100 Continue`, and pauses before the body.
pub async fn start_expect_upload(
  addr: SocketAddr,
  host: &str,
  creds: (&str, &[u8]),
  target: &str,
  body: &[u8],
  extra: &[(&str, &str)],
) -> ExpectUpload {
  let (path, raw_query) = target.split_once('?').unwrap_or((target, ""));
  let payload_hash = sha256_hex(body);
  let signed = sign_headers(
    &SignReq {
      method: "PUT",
      host,
      path,
      raw_query,
      access_key: creds.0,
      secret: creds.1,
      region: "us-east-1",
      service: "s3",
      body: b"",
      payload_sha256: Some(payload_hash.as_str()),
      security_token: None,
      extra_headers: &[],
    },
    now_secs_test(),
  )
  .expect("sign expect head");
  let mut head = format!(
    "PUT {target} HTTP/1.1\r\nHost: {host}\r\nAuthorization: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {payload_hash}\r\nContent-Length: {}\r\nExpect: 100-continue\r\n",
    signed.authorization,
    signed.amz_date,
    body.len()
  );
  for (k, v) in extra {
    head.push_str(&format!("{k}: {v}\r\n"));
  }
  head.push_str("\r\n");
  let mut stream = TcpStream::connect(current_net_core(), addr)
    .await
    .expect("tcp connect expect");
  write_all(&mut stream, head.as_bytes()).await;
  let interim = read_continue(&mut stream).await;
  assert_eq!(
    interim.status, 100,
    "expected 100 Continue, got {}",
    interim.status
  );
  ExpectUpload {
    stream,
    body: body.to_vec(),
  }
}

impl ExpectUpload {
  /// Sends `body[..prefix_len]` now and keeps the suffix pending for [`Self::finish`].
  pub async fn send_prefix(&mut self, prefix_len: usize) {
    let cut = prefix_len.min(self.body.len());
    write_all(&mut self.stream, &self.body[..cut]).await;
    self.body = self.body.split_off(cut);
  }

  /// Sends the paused body, reads the final response, and closes the connection.
  pub async fn finish(self) -> HttpResp {
    let Self { mut stream, body } = self;
    write_all(&mut stream, &body).await;
    let resp = read_http_resp(&mut stream, false).await;
    let _ = stream.close().await;
    resp
  }
}
