//! Tenant-sharded transactional trigger outbox over R03 colocated binary keys.

use std::{cell::RefCell, future::Future, rc::Rc};

use anydb_spi_kv::{KeyRange, KvPair, KvStore, KvTxn, WriteCond, WriteItem, WriteOp};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{EngineId, TableId, TenantId};
use anydb_spi_worker::{ErrorRecord, ErrorSink, FnPath, TriggerEvent, WorkerResult};
use hlc_clock::HlcTs;
use ihash::{HashSet, HashSetExt};

use crate::error::{TriggerErr, TriggerResult};

const OUTBOX_TABLE: TableId = sys_table_id::OUTBOX;
const TRIGGER_ERROR_TABLE: TableId = sys_table_id::TRIGGER_ERROR;
const SYS_PREFIX: u8 = b's';
const ROW_TAG: u8 = b'r';
const TENANT_SHARD_LEN: u16 = 8;
const TENANT_ROW_PREFIX_LEN: usize = 1 + 2 + 8 + 8 + 1;
const VALUE_VER_V1: u8 = 1;
const PAGE_SIZE: usize = 4096;
const ERR_LOOP_DEPTH_EXCEEDED: u16 = 1001;

/// Durable trigger delivery item staged inside the originating transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxItem {
  /// Committed trigger event envelope.
  pub event: TriggerEvent,
  /// Owning runner tenant identifier.
  pub tenant_id: TenantId,
  /// Target worker function path.
  pub target_path: FnPath,
  /// Suppresses `ErrorSink` recursion when `true`.
  pub is_alert_rule: bool,
  /// Earliest Unix millisecond timestamp eligible for delivery.
  pub next_attempt_ms: u64,
  /// Maximum delivery attempts before terminal failure.
  pub max_retry: u32,
  /// Base exponential backoff delay in milliseconds.
  pub base_backoff_ms: u64,
}

#[derive(Debug, icode::Encode, icode::Decode)]
struct OutboxEntry {
  event_id: u64,
  origin_tenant_id: u64,
  runner_tenant_id: u64,
  engine_id: u16,
  source_path: String,
  event_kind: String,
  commit_ts: u64,
  trace_id: u64,
  hop_depth: u8,
  truncated: bool,
  locator: Vec<u8>,
  inline_payload: Vec<u8>,
  next_attempt_ms: u64,
  rule_id: u64,
  target_module: String,
  target_sub_path: String,
  target_version: Option<String>,
  attempt: u32,
  max_retry: u32,
  base_backoff_ms: u64,
  is_alert_rule: bool,
}

#[derive(Debug, icode::Encode, icode::Decode)]
struct TriggerErrorRecord {
  error_id: u64,
  tenant_id: u64,
  rule_id: u64,
  trace_id: u64,
  hop_depth: u8,
  error_code: u16,
  message: String,
  created_ms: u64,
}

impl From<&OutboxItem> for OutboxEntry {
  fn from(item: &OutboxItem) -> Self {
    let event = &item.event;
    Self {
      event_id: event.event_id,
      origin_tenant_id: event.origin_tenant_id.get(),
      runner_tenant_id: event.runner_tenant_id.get(),
      engine_id: event.source.get(),
      source_path: event.source_path.as_ref().to_owned(),
      event_kind: event.event_kind.as_ref().to_owned(),
      commit_ts: event.ts.physical_ms,
      trace_id: event.trace_id,
      hop_depth: event.hop_depth,
      truncated: event.truncated,
      locator: event.locator.clone().unwrap_or_default(),
      inline_payload: event.payload.clone(),
      next_attempt_ms: item.next_attempt_ms,
      rule_id: 0,
      target_module: item.target_path.module.as_ref().to_owned(),
      target_sub_path: item.target_path.sub_path.as_ref().to_owned(),
      target_version: item.target_path.version.as_deref().map(str::to_owned),
      attempt: event.attempt.max(1),
      max_retry: item.max_retry.max(1),
      base_backoff_ms: item.base_backoff_ms,
      is_alert_rule: item.is_alert_rule,
    }
  }
}

impl OutboxEntry {
  fn into_item(self) -> OutboxItem {
    let origin_tenant_id = TenantId::new(self.origin_tenant_id).unwrap_or(TenantId::ROOT);
    let runner_tenant_id = TenantId::new(self.runner_tenant_id).unwrap_or(origin_tenant_id);
    let locator = (!self.locator.is_empty()).then_some(self.locator);
    let module = if self.target_module.is_empty() {
      String::from(self.source_path.as_str())
    } else {
      self.target_module
    };
    let sub_path = if self.target_sub_path.is_empty() {
      String::from("/")
    } else {
      self.target_sub_path
    };
    OutboxItem {
      event: TriggerEvent {
        event_id: self.event_id,
        source: EngineId::new(self.engine_id),
        source_path: self.source_path.into_boxed_str(),
        event_kind: self.event_kind.into_boxed_str(),
        ts: HlcTs::new(self.commit_ts, 0),
        attempt: self.attempt.max(1),
        payload: self.inline_payload,
        origin_tenant_id,
        runner_tenant_id,
        trace_id: self.trace_id,
        hop_depth: self.hop_depth,
        truncated: self.truncated,
        locator,
      },
      tenant_id: runner_tenant_id,
      target_path: FnPath {
        tenant_id: runner_tenant_id,
        module: module.into_boxed_str(),
        sub_path: sub_path.into_boxed_str(),
        version: self.target_version.map(String::into_boxed_str),
      },
      is_alert_rule: self.is_alert_rule,
      next_attempt_ms: self.next_attempt_ms,
      max_retry: self.max_retry.max(1),
      base_backoff_ms: self.base_backoff_ms,
    }
  }
}

fn tenant_main_prefix(tenant_id: TenantId, table_id: TableId) -> Vec<u8> {
  let mut out = Vec::with_capacity(TENANT_ROW_PREFIX_LEN);
  out.push(SYS_PREFIX);
  out.extend_from_slice(&TENANT_SHARD_LEN.to_be_bytes());
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.extend_from_slice(&table_id.get().to_be_bytes());
  out.push(ROW_TAG);
  out
}

fn tenant_row_key(tenant_id: TenantId, table_id: TableId, primary_key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(TENANT_ROW_PREFIX_LEN + primary_key.len());
  out.push(SYS_PREFIX);
  out.extend_from_slice(&TENANT_SHARD_LEN.to_be_bytes());
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.extend_from_slice(&table_id.get().to_be_bytes());
  out.push(ROW_TAG);
  out.extend_from_slice(primary_key);
  out
}

fn prefix_upper(prefix: &[u8]) -> Option<Vec<u8>> {
  let pos = prefix.iter().rposition(|&byte| byte < u8::MAX)?;
  let mut upper = prefix[..=pos].to_vec();
  upper[pos] += 1;
  Some(upper)
}

fn outbox_pk(next_attempt_ms: u64, event_id: u64) -> [u8; 16] {
  let mut out = [0_u8; 16];
  out[..8].copy_from_slice(&next_attempt_ms.to_be_bytes());
  out[8..16].copy_from_slice(&event_id.to_be_bytes());
  out
}

fn outbox_key(origin: TenantId, next_attempt_ms: u64, event_id: u64) -> Vec<u8> {
  tenant_row_key(origin, OUTBOX_TABLE, &outbox_pk(next_attempt_ms, event_id))
}

fn wrap_payload(payload: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(1 + payload.len());
  out.push(VALUE_VER_V1);
  out.extend_from_slice(payload);
  out
}

fn unwrap_payload(raw: &[u8]) -> TriggerResult<&[u8]> {
  let Some((&ver, body)) = raw.split_first() else {
    return Err(TriggerErr::Codec(Box::from("empty outbox value")));
  };
  if ver != VALUE_VER_V1 {
    return Err(TriggerErr::Codec(Box::from(
      "unsupported outbox value version",
    )));
  }
  Ok(body)
}

fn encode_item(item: &OutboxItem) -> TriggerResult<Vec<u8>> {
  Ok(wrap_payload(&icode::encode(&OutboxEntry::from(item))))
}

fn decode_item(raw: &[u8]) -> TriggerResult<OutboxItem> {
  let payload = unwrap_payload(raw)?;
  let entry: OutboxEntry =
    icode::decode(payload).map_err(|_| TriggerErr::Codec(Box::from("outbox decode")))?;
  Ok(entry.into_item())
}

fn decode_outbox_key(key: &[u8]) -> Option<(TenantId, u64, u64)> {
  if key.len() != TENANT_ROW_PREFIX_LEN + 16 || key[0] != SYS_PREFIX {
    return None;
  }
  let shard_len = u16::from_be_bytes(key[1..3].try_into().ok()?);
  if shard_len != TENANT_SHARD_LEN || key[19] != ROW_TAG {
    return None;
  }
  let tenant_id = TenantId::new(u64::from_be_bytes(key[3..11].try_into().ok()?))?;
  let table_id = TableId::new(u64::from_be_bytes(key[11..19].try_into().ok()?));
  if table_id != OUTBOX_TABLE {
    return None;
  }
  let next_attempt_ms = u64::from_be_bytes(key[20..28].try_into().ok()?);
  let event_id = u64::from_be_bytes(key[28..36].try_into().ok()?);
  Some((tenant_id, next_attempt_ms, event_id))
}

fn map_err_code(code: &str) -> u16 {
  if code == "LOOP_DEPTH_EXCEEDED" {
    return ERR_LOOP_DEPTH_EXCEEDED;
  }
  let raw = ihash::hash64(code.as_bytes()) as u16;
  if raw == 0 { 1 } else { raw }
}

fn error_row_item(rec: &ErrorRecord) -> TriggerResult<WriteItem> {
  let tenant_id = rec.tenant_id;
  let row = TriggerErrorRecord {
    error_id: rec.event_id,
    tenant_id: tenant_id.get(),
    rule_id: 0,
    trace_id: rec.event_id,
    hop_depth: rec.attempt.min(u32::from(u8::MAX)) as u8,
    error_code: map_err_code(rec.err_code.as_ref()),
    message: format!("{}: {}", rec.err_code, rec.err_msg),
    created_ms: rec.ts.physical_ms,
  };
  let key = tenant_row_key(tenant_id, TRIGGER_ERROR_TABLE, &rec.event_id.to_be_bytes());
  Ok(WriteItem {
    key,
    op: WriteOp::Put(wrap_payload(&icode::encode(&row))),
    cond: WriteCond::None,
  })
}

/// `!Send` transactional trigger outbox contract.
pub trait TriggerOutbox {
  /// Stages an outbox item inside the caller's active transaction.
  fn enqueue_in_txn<T: KvTxn>(&self, txn: &mut T, item: &OutboxItem) -> TriggerResult<()>;

  /// Polls items with `next_attempt_ms <= now_ms` ordered by schedule time.
  fn poll_ready(
    &self,
    now_ms: u64,
    limit: usize,
  ) -> impl Future<Output = TriggerResult<Vec<OutboxItem>>>;

  /// Idempotently claims an event identifier before delivery; returns `true` when newly claimed.
  fn claim(&self, _item: &OutboxItem) -> TriggerResult<bool> {
    Ok(true)
  }

  /// Releases a claimed event identifier after a retryable or failed terminal attempt.
  fn release(&self, _item: &OutboxItem) {}

  /// Returns the earliest scheduled delivery timestamp still pending, if any.
  fn next_due_ms(&self) -> impl Future<Output = TriggerResult<Option<u64>>> {
    async move { Ok(None) }
  }

  /// Deletes a completed or terminally failed outbox item.
  fn ack(&self, item: &OutboxItem) -> impl Future<Output = TriggerResult<()>>;

  /// Atomically moves a retryable item to its next backoff slot.
  fn reschedule(
    &self,
    item: &OutboxItem,
    next_attempt_ms: u64,
    next_attempt: u32,
  ) -> impl Future<Output = TriggerResult<()>>;

  /// Writes one terminal error and deletes the outbox row in one atomic batch.
  ///
  /// Returns `Ok(false)` when the backend does not support atomic terminal writes
  /// and the dispatcher must fall back to `ErrorSink` followed by [`Self::ack`].
  fn complete_terminal(
    &self,
    _item: &OutboxItem,
    _rec: &ErrorRecord,
  ) -> impl Future<Output = TriggerResult<bool>> {
    async move { Ok(false) }
  }
}

struct ClaimSet {
  inner: HashSet<(TenantId, u64)>,
}

impl ClaimSet {
  fn new() -> Self {
    Self {
      inner: HashSet::new(),
    }
  }

  fn insert(&mut self, tenant_id: TenantId, event_id: u64) -> bool {
    self.inner.insert((tenant_id, event_id))
  }

  fn remove(&mut self, tenant_id: TenantId, event_id: u64) {
    self.inner.remove(&(tenant_id, event_id));
  }
}

/// Tenant-shard R03 colocated trigger outbox implementation.
#[derive(Clone)]
pub struct SysTriggerOutbox<S> {
  store: S,
  claimed: Rc<RefCell<ClaimSet>>,
  configured_tenant_li: Rc<Vec<TenantId>>,
  atomic_terminal: bool,
}

/// Backwards-compatible alias for the sharded outbox implementation.
pub type KvTriggerOutbox<S> = SysTriggerOutbox<S>;

impl<S: KvStore> SysTriggerOutbox<S> {
  /// Wraps a KV store handle and discovers tenant outbox shards from the store.
  pub fn new(store: S) -> Self {
    Self {
      store,
      claimed: Rc::new(RefCell::new(ClaimSet::new())),
      configured_tenant_li: Rc::new(Vec::new()),
      atomic_terminal: true,
    }
  }

  /// Restricts scans to an explicit tenant shard list instead of all system shards.
  pub fn with_tenants(store: S, tenant_li: Vec<TenantId>) -> Self {
    Self {
      store,
      claimed: Rc::new(RefCell::new(ClaimSet::new())),
      configured_tenant_li: Rc::new(tenant_li),
      atomic_terminal: true,
    }
  }

  /// Delegates terminal errors to the configured `ErrorSink` before a separate ack.
  #[must_use]
  pub const fn with_external_error_sink(mut self) -> Self {
    self.atomic_terminal = false;
    self
  }

  async fn scan_range(&self, start: Vec<u8>, end: Vec<u8>) -> TriggerResult<Vec<KvPair>> {
    if !end.is_empty() && start >= end {
      return Ok(Vec::new());
    }
    let mut out = Vec::new();
    let mut cursor = start;
    loop {
      let range = KeyRange::forward(cursor.clone(), end.clone(), PAGE_SIZE);
      let pair_li = self
        .store
        .scan(&range, None, None)
        .await
        .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
      let page_len = pair_li.len();
      out.extend(pair_li);
      if page_len < PAGE_SIZE {
        break;
      }
      let Some(last) = out.last().map(|pair| &pair.key) else {
        break;
      };
      let mut next = last.clone();
      next.push(0);
      cursor = next;
    }
    Ok(out)
  }

  async fn scan_outbox_rows(&self) -> TriggerResult<Vec<(TenantId, OutboxItem)>> {
    let mut row_li = Vec::new();
    if self.configured_tenant_li.is_empty() {
      let start = vec![SYS_PREFIX];
      let end = prefix_upper(&start).unwrap_or_else(|| vec![SYS_PREFIX + 1]);
      let pair_li = self.scan_range(start, end).await?;
      for pair in pair_li {
        let Some((tenant_id, ..)) = decode_outbox_key(&pair.key) else {
          continue;
        };
        row_li.push((tenant_id, decode_item(&pair.val)?));
      }
    } else {
      for tenant_id in self.configured_tenant_li.iter().copied() {
        let start = tenant_main_prefix(tenant_id, OUTBOX_TABLE);
        let end = prefix_upper(&start).unwrap_or_default();
        let pair_li = self.scan_range(start, end).await?;
        for pair in pair_li {
          let Some((row_tenant, ..)) = decode_outbox_key(&pair.key) else {
            continue;
          };
          row_li.push((row_tenant, decode_item(&pair.val)?));
        }
      }
    }
    Ok(row_li)
  }
}

impl<S: KvStore> TriggerOutbox for SysTriggerOutbox<S> {
  fn enqueue_in_txn<T: KvTxn>(&self, txn: &mut T, item: &OutboxItem) -> TriggerResult<()> {
    let val = encode_item(item)?;
    let key = outbox_key(
      item.event.origin_tenant_id,
      item.next_attempt_ms,
      item.event.event_id,
    );
    txn
      .put(key, val)
      .map_err(|e| TriggerErr::Store(e.to_string().into()))
  }

  async fn poll_ready(&self, now_ms: u64, limit: usize) -> TriggerResult<Vec<OutboxItem>> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    let mut due_li: Vec<(TenantId, OutboxItem)> = self
      .scan_outbox_rows()
      .await?
      .into_iter()
      .filter(|(_, item)| item.next_attempt_ms <= now_ms)
      .collect();
    due_li.sort_by_key(|(tenant_id, item)| {
      (item.next_attempt_ms, item.event.event_id, tenant_id.get())
    });
    let mut out = Vec::with_capacity(limit.min(due_li.len()));
    for (_, item) in due_li {
      if out.len() >= limit {
        break;
      }
      if self.claim(&item)? {
        out.push(item);
      }
    }
    Ok(out)
  }

  fn claim(&self, item: &OutboxItem) -> TriggerResult<bool> {
    Ok(
      self
        .claimed
        .borrow_mut()
        .insert(item.event.origin_tenant_id, item.event.event_id),
    )
  }

  fn release(&self, item: &OutboxItem) {
    self
      .claimed
      .borrow_mut()
      .remove(item.event.origin_tenant_id, item.event.event_id);
  }

  async fn next_due_ms(&self) -> TriggerResult<Option<u64>> {
    Ok(
      self
        .scan_outbox_rows()
        .await?
        .into_iter()
        .map(|(_, item)| item.next_attempt_ms)
        .min(),
    )
  }

  async fn ack(&self, item: &OutboxItem) -> TriggerResult<()> {
    let del = WriteItem {
      key: outbox_key(
        item.event.origin_tenant_id,
        item.next_attempt_ms,
        item.event.event_id,
      ),
      op: WriteOp::Delete,
      cond: WriteCond::None,
    };
    self
      .store
      .write_batch(&[del], None)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    self.release(item);
    Ok(())
  }

  async fn reschedule(
    &self,
    item: &OutboxItem,
    next_attempt_ms: u64,
    next_attempt: u32,
  ) -> TriggerResult<()> {
    let mut next = item.clone();
    next.next_attempt_ms = next_attempt_ms;
    next.event.attempt = next_attempt;
    let val = encode_item(&next)?;
    let origin = item.event.origin_tenant_id;
    let ops = [
      WriteItem {
        key: outbox_key(origin, item.next_attempt_ms, item.event.event_id),
        op: WriteOp::Delete,
        cond: WriteCond::None,
      },
      WriteItem {
        key: outbox_key(origin, next_attempt_ms, item.event.event_id),
        op: WriteOp::Put(val),
        cond: WriteCond::None,
      },
    ];
    self
      .store
      .write_batch(&ops, None)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    self.release(item);
    Ok(())
  }

  async fn complete_terminal(&self, item: &OutboxItem, rec: &ErrorRecord) -> TriggerResult<bool> {
    if !self.atomic_terminal {
      return Ok(false);
    }
    let ops = [
      WriteItem {
        key: outbox_key(
          item.event.origin_tenant_id,
          item.next_attempt_ms,
          item.event.event_id,
        ),
        op: WriteOp::Delete,
        cond: WriteCond::None,
      },
      error_row_item(rec)?,
    ];
    self
      .store
      .write_batch(&ops, None)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    self.release(item);
    Ok(true)
  }
}

/// Unified `trigger_error` sink for terminal trigger failures.
pub struct SysErrorSink<S> {
  store: S,
}

impl<S> SysErrorSink<S> {
  /// Wraps one KV store handle used for the unified trigger error table.
  pub const fn new(store: S) -> Self {
    Self { store }
  }
}

impl<S: KvStore> ErrorSink for SysErrorSink<S> {
  async fn record_error(&self, rec: ErrorRecord) -> WorkerResult<()> {
    let item = error_row_item(&rec)
      .map_err(|err| anydb_spi_worker::WorkerErr::Db(err.to_string().into()))?;
    self
      .store
      .write_batch(&[item], None)
      .await
      .map(|_| ())
      .map_err(|e| anydb_spi_worker::WorkerErr::Db(e.to_string().into()))
  }
}
