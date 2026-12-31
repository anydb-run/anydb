//! Test helpers for bucket notification scoping, outbox delivery, and KV accounting.

use core::{
  cell::Cell,
  net::SocketAddr,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_net::Shutdown;
use anydb_obj_s3::key::decode_cleanup_bucket_key;
use anydb_rel_sys::{OutboxEntry, TriggerRuleRecord};
use anydb_s3_gateway::{DirectFileBody, DirectFileDuplicate, S3GatewayCfg, bind_s3_gateway};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
  WriteOp,
};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_rel::{RelRow, RowKeyAad, SpiRowCodec};
use anydb_spi_tenant::{AuthSession, EventScope, sys_table_id};
use anydb_spi_type::{DeadlineMs, EngineId, Epoch, HlcTs, KeyspaceId, RowScratch, TenantId};
use anydb_tenant::{RuleArgs, TenantPlane};
use hio::spawn_local;

use crate::common::{HttpResp, send_signed, setup_tenant_owner};

/// Authenticated tenant credentials and session used by notification tests.
pub struct TenantUser {
  /// Tenant identifier.
  pub tenant_id: TenantId,
  /// Owner session for control-plane rule registration.
  pub session: AuthSession,
  /// SigV4 access key identifier.
  pub ak: String,
  /// SigV4 secret key.
  pub sk: Vec<u8>,
}

impl TenantUser {
  /// Returns `(access_key, secret)` for signed S3 requests.
  pub fn creds(&self) -> (&str, &[u8]) {
    (&self.ak, &self.sk)
  }
}

/// Creates a tenant and captures its owner session and S3 credentials.
pub async fn setup_user(
  plane: &TenantPlane<MemKvStore>,
  name: &str,
  slug: &str,
  secret: &[u8],
) -> TenantUser {
  let (tenant_id, session, ak, sk) = setup_tenant_owner(plane, name, slug, secret).await;
  TenantUser {
    tenant_id,
    session,
    ak,
    sk,
  }
}

/// Sends a signed `PUT /{bucket}` request.
pub async fn put_bucket(addr: SocketAddr, host: &str, bucket: &str, user: &TenantUser) -> HttpResp {
  send_signed(
    addr,
    host,
    "PUT",
    &format!("/{bucket}"),
    user.creds(),
    &[],
    b"",
  )
  .await
}

/// Sends a signed `PUT /{bucket}?notification` request.
pub async fn put_notify(
  addr: SocketAddr,
  host: &str,
  bucket: &str,
  user: &TenantUser,
  xml: &str,
) -> HttpResp {
  send_signed(
    addr,
    host,
    "PUT",
    &format!("/{bucket}?notification"),
    user.creds(),
    &[],
    xml.as_bytes(),
  )
  .await
}

/// Sends a signed `GET /{bucket}?notification` request.
pub async fn get_notify(addr: SocketAddr, host: &str, bucket: &str, user: &TenantUser) -> HttpResp {
  send_signed(
    addr,
    host,
    "GET",
    &format!("/{bucket}?notification"),
    user.creds(),
    &[],
    b"",
  )
  .await
}

/// Asserts a notification XML response and its expected target visibility.
pub fn assert_notify_xml(resp: &HttpResp, label: &str, contains: &[&str], absent: &[&str]) {
  assert_eq!(resp.status, 200, "{label}: {}", resp.body_str());
  for text in contains {
    assert!(
      resp.body_str().contains(text),
      "{label}: missing {text} in {}",
      resp.body_str()
    );
  }
  for text in absent {
    assert!(
      !resp.body_str().contains(text),
      "{label}: unexpected {text} in {}",
      resp.body_str()
    );
  }
}

/// Sends a signed `PUT /{bucket}/{key}` object write.
pub async fn put_object(
  addr: SocketAddr,
  host: &str,
  bucket: &str,
  key: &str,
  user: &TenantUser,
  body: &[u8],
) -> HttpResp {
  send_signed(
    addr,
    host,
    "PUT",
    &format!("/{bucket}/{key}"),
    user.creds(),
    &[],
    body,
  )
  .await
}

/// Sends a signed `DELETE /{bucket}/{key}` request.
pub async fn delete_object(
  addr: SocketAddr,
  host: &str,
  bucket: &str,
  key: &str,
  user: &TenantUser,
) -> HttpResp {
  send_signed(
    addr,
    host,
    "DELETE",
    &format!("/{bucket}/{key}"),
    user.creds(),
    &[],
    b"",
  )
  .await
}

/// Sends a signed `DELETE /{bucket}` request.
pub async fn delete_bucket(
  addr: SocketAddr,
  host: &str,
  bucket: &str,
  user: &TenantUser,
) -> HttpResp {
  send_signed(
    addr,
    host,
    "DELETE",
    &format!("/{bucket}"),
    user.creds(),
    &[],
    b"",
  )
  .await
}

/// Sends `PUT /{bucket}` and asserts `200 OK`.
pub async fn put_bucket_ok(addr: SocketAddr, host: &str, bucket: &str, user: &TenantUser) {
  assert_eq!(put_bucket(addr, host, bucket, user).await.status, 200);
}

/// Sends `PUT /{bucket}?notification` and asserts `200 OK`.
pub async fn put_notify_ok(
  addr: SocketAddr,
  host: &str,
  bucket: &str,
  user: &TenantUser,
  xml: &str,
) {
  assert_eq!(put_notify(addr, host, bucket, user, xml).await.status, 200);
}

/// Sends `PUT /{bucket}/{key}` and asserts `200 OK`.
pub async fn put_object_ok(
  addr: SocketAddr,
  host: &str,
  bucket: &str,
  key: &str,
  user: &TenantUser,
  body: &[u8],
) {
  assert_eq!(
    put_object(addr, host, bucket, key, user, body).await.status,
    200
  );
}

/// Sends `DELETE /{bucket}/{key}` and asserts `204 No Content`.
pub async fn delete_object_ok(
  addr: SocketAddr,
  host: &str,
  bucket: &str,
  key: &str,
  user: &TenantUser,
) {
  assert_eq!(
    delete_object(addr, host, bucket, key, user).await.status,
    204
  );
}

/// Sends `DELETE /{bucket}` and asserts `204 No Content`.
pub async fn delete_bucket_ok(addr: SocketAddr, host: &str, bucket: &str, user: &TenantUser) {
  assert_eq!(delete_bucket(addr, host, bucket, user).await.status, 204);
}

/// Endpoint and credentials addressed by one notification visibility check.
pub struct NotifyEndpoint<'a> {
  /// Gateway listen address.
  pub addr: SocketAddr,
  /// HTTP `Host` header value for the gateway.
  pub host: &'a str,
  /// Bucket name under inspection.
  pub bucket: &'a str,
  /// Credentials used to sign the request.
  pub user: &'a TenantUser,
}

/// Fetches `GET /{bucket}?notification` and asserts target visibility.
pub async fn check_notify(ep: NotifyEndpoint<'_>, label: &str, contains: &[&str], absent: &[&str]) {
  let resp = get_notify(ep.addr, ep.host, ep.bucket, ep.user).await;
  assert_notify_xml(&resp, label, contains, absent);
}

/// Starts an independent gateway instance over shared KV and object stores.
pub async fn start_gateway<K, O>(
  kv: K,
  obj: O,
) -> (SocketAddr, String, Shutdown, hio::JoinHandle<()>)
where
  K: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  DirectFileDuplicate<O>: DirectFileBody,
{
  let stop = Shutdown::new();
  let cfg = S3GatewayCfg {
    base_domain: None,
    max_skew_secs: None,
    cleanup_sweep_interval: None,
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
  (addr, host, stop, srv)
}

/// Builds a `NotificationConfiguration` XML document with one PUT rule per entry.
pub fn notify_xml(rule_li: &[(&str, &str)]) -> String {
  let mut xml = String::from("<NotificationConfiguration>");
  for (idx, (target, prefix)) in rule_li.iter().enumerate() {
    xml.push_str(&format!(
      "<CloudFunctionConfiguration><Id>r{idx}</Id><Filter><S3Key><FilterRule><Name>prefix</Name><Value>{prefix}</Value></FilterRule></S3Key></Filter><Event>s3:ObjectCreated:Put</Event><CloudFunction>{target}</CloudFunction></CloudFunctionConfiguration>"
    ));
  }
  xml.push_str("</NotificationConfiguration>");
  xml
}

/// Registers one explicit tenant-level S3 trigger rule outside bucket notifications.
pub async fn register_generic_put_rule(
  plane: &TenantPlane<MemKvStore>,
  session: &AuthSession,
  pattern: &str,
  target: &str,
) -> TriggerRuleRecord {
  plane
    .register_rule(&RuleArgs {
      caller: session,
      scope: EventScope::SelfOnly,
      engine_id: EngineId::S3,
      source_pattern: pattern,
      target_fn_path: target,
      max_attempts: 3,
      base_backoff_ms: 100,
      max_depth: 2,
      is_alert_rule: false,
    })
    .await
    .expect("register generic rule")
}

/// Resolves the active bucket resource id for `tenant_id`.
pub async fn bucket_id(plane: &TenantPlane<MemKvStore>, tenant_id: TenantId, bucket: &str) -> u64 {
  plane
    .resource_by_name(tenant_id, "default", EngineId::S3.get(), bucket)
    .await
    .expect("lookup bucket")
    .expect("bucket exists")
    .resource_id
}

/// One decoded outbox row observed by the independent test executor.
pub struct OutboxRow {
  /// Raw R03 row key used to acknowledge delivery.
  pub key: Vec<u8>,
  /// Matched trigger rule identifier that staged the outbox row.
  pub rule_id: u64,
  /// Canonical source path of the staged event.
  pub source_path: String,
  /// Staged event kind (`put`, `post`, `copy`, `complete_multipart`, `delete`, ...).
  pub event_kind: String,
  /// Causal trace identifier from the staged outbox envelope.
  pub trace_id: u64,
  /// Target worker module path of the matched rule.
  pub target_path: String,
}

/// Scans and decodes all outbox rows of one tenant directly from KV.
pub async fn outbox_rows(kv: &MemKvStore, tid: TenantId) -> Vec<OutboxRow> {
  let mut prefix = Vec::with_capacity(18);
  prefix.push(b's');
  prefix.push(8);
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
      out.push(OutboxRow {
        key: pair.key,
        rule_id: entry.rule_id,
        source_path: env.source_path,
        event_kind: env.event_kind,
        trace_id: env.trace_id,
        target_path: env.target_module,
      });
    }
  }
  out
}

/// Returns `true` when an outbox row matches `source` and `target`.
pub fn outbox_has(rows: &[OutboxRow], source: &str, target: &str) -> bool {
  rows
    .iter()
    .any(|row| row.source_path == source && row.target_path == target)
}

/// Asserts outbox targets for one source path.
pub fn assert_outbox(
  rows: &[OutboxRow],
  source: &str,
  present: &[&str],
  absent: &[&str],
  label: &str,
) {
  for target in present {
    assert!(
      outbox_has(rows, source, target),
      "{label}: missing outbox target {target} for {source}"
    );
  }
  for target in absent {
    assert!(
      !outbox_has(rows, source, target),
      "{label}: unexpected outbox target {target} for {source}"
    );
  }
}

/// Independent outbox executor that delivers matching rows and acknowledges them in KV.
pub async fn deliver_outbox(
  kv: &MemKvStore,
  tid: TenantId,
  target: &str,
  source_filter: Option<&str>,
) -> Vec<(String, String)> {
  let rows = outbox_rows(kv, tid).await;
  let mut delivered = Vec::new();
  let mut fence_li: Vec<ShardFence> = Vec::new();
  let mut item_li = Vec::new();
  for row in rows {
    if row.target_path != target || source_filter.is_some_and(|source| row.source_path != source) {
      continue;
    }
    delivered.push((row.source_path, row.event_kind));
    let fence = kv.shard_fence(&row.key).expect("shard fence");
    if !fence_li
      .iter()
      .any(|existing| existing.shard == fence.shard)
    {
      fence_li.push(fence);
    }
    item_li.push(WriteItem {
      key: row.key,
      op: WriteOp::Delete,
      cond: WriteCond::None,
    });
  }
  if !item_li.is_empty() {
    kv.write_batch(&fence_li, &item_li, None)
      .await
      .expect("ack outbox rows");
  }
  delivered
}

/// Returns whether a trigger-table index key scan is present in `range`.
fn is_trigger_index_scan(range: &KeyRange) -> bool {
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
  tail.starts_with(&table_bytes) && tail.get(table_bytes.len()) == Some(&b'i')
}

/// KV wrapper counting write transactions, write batches, trigger index scans, and retire faults.
#[derive(Clone)]
pub struct ProbeStore {
  /// Underlying in-memory store shared with the test plane.
  pub inner: MemKvStore,
  write_commits: Rc<Cell<usize>>,
  write_batches: Rc<Cell<usize>>,
  rule_index_scans: Rc<Cell<usize>>,
  fail_retire: Rc<Cell<bool>>,
}

impl ProbeStore {
  /// Wraps `inner` with fresh probes.
  pub fn new(inner: MemKvStore) -> Self {
    Self {
      inner,
      write_commits: Rc::new(Cell::new(0)),
      write_batches: Rc::new(Cell::new(0)),
      rule_index_scans: Rc::new(Cell::new(0)),
      fail_retire: Rc::new(Cell::new(false)),
    }
  }

  /// Returns `(write_commits, write_batches, trigger_index_scans)`.
  pub fn snapshot(&self) -> (usize, usize, usize) {
    (
      self.write_commits.get(),
      self.write_batches.get(),
      self.rule_index_scans.get(),
    )
  }

  /// Arms or disarms a lost-commit reply for the next S3 retire transaction.
  pub fn set_fail_retire_commit(&self, armed: bool) {
    self.fail_retire.set(armed);
  }

  /// Returns whether the one-shot retire fault is still armed.
  pub fn retire_fault_armed(&self) -> bool {
    self.fail_retire.get()
  }
}

/// Transaction wrapper used by [`ProbeStore`].
pub struct ProbeTxn {
  inner: MemKvTxn,
  write_commits: Rc<Cell<usize>>,
  rule_index_scans: Rc<Cell<usize>>,
  fail_retire: Rc<Cell<bool>>,
  has_write: bool,
  has_retire_marker: bool,
}

impl ProbeTxn {
  fn mark_write(&mut self) {
    self.has_write = true;
  }
}

macro_rules! forward_txn_read {
  ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
    $(async fn $name(&self, $($arg: $ty),*) -> $ret { self.inner.$name($($arg),*).await })*
  };
}

impl KvTxn for ProbeTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  forward_txn_read! {
    get(k: &[u8], dl: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>>;
    batch_get(ks: &[&[u8]], dl: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>>;
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    if is_trigger_index_scan(range) {
      self
        .rule_index_scans
        .set(self.rule_index_scans.get().saturating_add(1));
    }
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if is_trigger_index_scan(range) {
      self
        .rule_index_scans
        .set(self.rule_index_scans.get().saturating_add(1));
    }
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.mark_write();
    self.has_retire_marker |= decode_cleanup_bucket_key(&key).is_some();
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.mark_write();
    self.has_retire_marker |= decode_cleanup_bucket_key(&key).is_some();
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.mark_write();
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.mark_write();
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
    let has_write = self.has_write;
    let write_commits = Rc::clone(&self.write_commits);
    let fail_retire = Rc::clone(&self.fail_retire);
    let fail = self.has_retire_marker && fail_retire.get();
    if fail {
      fail_retire.set(false);
    }
    let result = self.inner.commit(fence_li, deadline).await;
    if has_write && result.is_ok() {
      write_commits.set(write_commits.get().saturating_add(1));
    }
    if fail {
      return Err(KvErr::Undetermined);
    }
    result
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

macro_rules! forward_store {
  ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
    $(async fn $name(&self, $($arg: $ty),*) -> $ret { self.inner.$name($($arg),*).await })*
  };
}

impl KvStore for ProbeStore {
  type Txn = ProbeTxn;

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
    scan_into(r: &KeyRange, ts: Option<HlcTs>, out: &mut KvBatch, dl: Option<DeadlineMs>) -> KvResult<ScanStatus>;
    delete_range(f: &[ShardFence], s: &[u8], e: &[u8], dl: Option<DeadlineMs>) -> KvResult<u64>;
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self
      .write_batches
      .set(self.write_batches.get().saturating_add(1));
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(ProbeTxn {
      inner: self.inner.begin(deadline).await?,
      write_commits: Rc::clone(&self.write_commits),
      rule_index_scans: Rc::clone(&self.rule_index_scans),
      fail_retire: Rc::clone(&self.fail_retire),
      has_write: false,
      has_retire_marker: false,
    })
  }
}

impl CdcSource for ProbeStore {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

/// Decodes `(source_path, event_kind)` pairs from the tenant outbox table.
pub fn decode_outbox_entries(kv: &MemKvStore, tid: TenantId) -> Vec<(String, String)> {
  let mut prefix = Vec::with_capacity(18);
  prefix.push(b's');
  prefix.push(8);
  prefix.extend_from_slice(&tid.get().to_be_bytes());
  prefix.extend_from_slice(&sys_table_id::OUTBOX.get().to_be_bytes());
  let end = ordkey::prefix_end(&prefix).expect("end");
  let range = KeyRange::forward(prefix, end, 100);
  let mut fut = pin!(kv.scan(&range, None, None));
  let mut cx = Context::from_waker(Waker::noop());
  let pairs = match fut.as_mut().poll(&mut cx) {
    Poll::Ready(Ok(v)) => v,
    _ => Vec::new(),
  };
  let mut scratch = RowScratch::new();
  let mut out = Vec::new();
  for pair in pairs {
    let aad = RowKeyAad::new(KeyspaceId::default(), &pair.key);
    if let Ok(decoded) = SpiRowCodec.decode_row_with_aad(&[], &pair.val, &[], &mut scratch, aad)
      && let Ok(entry) = OutboxEntry::decode(&decoded)
      && let Ok(env) = entry.decode_envelope()
    {
      out.push((env.source_path, env.event_kind));
    }
  }
  out
}
