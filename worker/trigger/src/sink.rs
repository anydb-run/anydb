//! Codec helpers and R03 `trigger_error` sink for the trigger outbox.

use std::{
  cell::{Cell, RefCell},
  cmp::Ordering,
  collections::{BinaryHeap, VecDeque},
  mem,
};

use anydb_rel_sys::{
  OUTBOX_SCHEMA, OutboxEntry, OutboxEnvelope, TRIGGER_ERROR_SCHEMA, TriggerErrorRecord,
  schema_to_table_meta,
};
use anydb_spi_kv::{KeyRange, KvErr, KvStore};
use anydb_spi_rel::{
  RelErr, RelStaticTable, RelTxn, RowBatch, ShardKey, decode_static_row_with,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, EngineId, RowScratch, SchemaId, TableId, TenantId};
use anydb_spi_worker::{ErrorRecord, ErrorSink, FnPath, TriggerEvent, WorkerErr, WorkerResult};
use anydb_store::{
  DecodedKey, KvRelEngine, decode_kv_key, rel_colocated_domain_range, rel_table_range,
};
use hlc_clock::HlcTs;
use ihash::HashSet;

use crate::{
  error::{TriggerErr, TriggerResult},
  outbox::OutboxItem,
};

const ERR_LOOP_DEPTH_EXCEEDED: u16 = 1001;
const ERR_TIMEOUT: u16 = 1002;
const ERR_EGRESS_DENIED: u16 = 1003;
const ERR_IO: u16 = 1004;
const ERR_HTTP_STATUS: u16 = 1005;
const ERR_BAD_RESPONSE: u16 = 1006;
const ERR_DB_ERROR: u16 = 1007;
const ERR_EXEC_FAILED: u16 = 1008;
const ERR_RULE_REJECTED: u16 = 1009;
const ERR_CRON_EXEC_FAILED: u16 = 1010;
const ERR_CRON_EXEC_TIMEOUT: u16 = 1011;
const ERR_BATCH_SHORT_REPLY: u16 = 1012;
const ERR_RETRY_EXHAUSTED: u16 = 1013;
const ERR_UNMAPPED_BASE: u16 = 2000;
const ENQUEUE_RING_CAP: usize = 4096;
const PENDING_EXTERNAL_CAP: usize = 256;
const EXTERNAL_PROBE_TTL: u8 = 8;

#[derive(Eq, PartialEq)]
pub(crate) struct ReadyCandidate {
  pub(crate) next_attempt_ms: u64,
  pub(crate) event_id: u64,
  pub(crate) tenant_id: TenantId,
  pub(crate) raw_val: Vec<u8>,
}

impl Ord for ReadyCandidate {
  fn cmp(&self, other: &Self) -> Ordering {
    (self.next_attempt_ms, self.event_id, self.tenant_id.get()).cmp(&(
      other.next_attempt_ms,
      other.event_id,
      other.tenant_id.get(),
    ))
  }
}

impl PartialOrd for ReadyCandidate {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

pub(crate) struct ReadyScanState {
  pub(crate) heap: BinaryHeap<ReadyCandidate>,
  pub(crate) batch: RowBatch,
  pub(crate) scratch: RowScratch,
}

pub(crate) fn is_txn_conflict(err: &RelErr) -> bool {
  matches!(
    err,
    RelErr::Kv(kv_err) if matches!(kv_err.as_ref(), KvErr::Conflict | KvErr::KeyLocked)
  )
}

pub(crate) fn outbox_shard_probe(
  target_table: TableId,
  tenant_id: TenantId,
) -> TriggerResult<Vec<u8>> {
  let shard = ShardKey::from_u64(tenant_id.get());
  rel_table_range(true, shard.as_slice(), target_table)
    .map(|(start, _)| start)
    .map_err(|err| TriggerErr::Store(err.to_string().into()))
}

struct LocalEnqueueSignal {
  seq: u64,
  ring: VecDeque<(u64, TenantId)>,
}

thread_local! {
  static LOCAL_ENQUEUE_SIGNAL: RefCell<LocalEnqueueSignal> = const {
    RefCell::new(LocalEnqueueSignal {
      seq: 0,
      ring: VecDeque::new(),
    })
  };
}

pub(crate) fn local_enqueue_seq() -> u64 {
  LOCAL_ENQUEUE_SIGNAL.with(|sig| sig.borrow().seq)
}

pub(crate) fn publish_local_enqueued_tenant(tenant_id: TenantId) {
  LOCAL_ENQUEUE_SIGNAL.with(|sig| {
    let mut sig = sig.borrow_mut();
    sig.seq = sig.seq.saturating_add(1);
    let seq = sig.seq;
    if sig.ring.len() >= ENQUEUE_RING_CAP {
      let _ = sig.ring.pop_front();
    }
    sig.ring.push_back((seq, tenant_id));
  });
}

enum LocalEnqueueDelta {
  UpToDate,
  Candidates {
    head_seq: u64,
    tenant_li: Vec<TenantId>,
  },
  Overflowed,
}

fn collect_local_enqueued_tenants(since_seq: u64) -> LocalEnqueueDelta {
  LOCAL_ENQUEUE_SIGNAL.with(|sig| {
    let sig = sig.borrow();
    if sig.seq == since_seq {
      return LocalEnqueueDelta::UpToDate;
    }
    let Some(&(oldest_seq, _)) = sig.ring.front() else {
      return LocalEnqueueDelta::Overflowed;
    };
    if oldest_seq > since_seq.saturating_add(1) {
      return LocalEnqueueDelta::Overflowed;
    }
    let mut tenant_li = Vec::new();
    for &(seq, tid) in &sig.ring {
      if seq > since_seq {
        tenant_li.push(tid);
      }
    }
    LocalEnqueueDelta::Candidates {
      head_seq: sig.seq,
      tenant_li,
    }
  })
}

async fn tenant_has_outbox_rows<S: KvStore>(
  store: &S,
  target_table: TableId,
  tenant_id: TenantId,
) -> TriggerResult<bool> {
  let shard = ShardKey::from_u64(tenant_id.get());
  let (start, end) = rel_table_range(true, shard.as_slice(), target_table)
    .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
  let range = KeyRange::forward(start, end, 1);
  let pair_li = store
    .scan(&range, None, None)
    .await
    .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
  Ok(!pair_li.is_empty())
}

pub(crate) async fn sync_local_enqueued_tenants<S: KvStore>(
  store: &S,
  target_table: TableId,
  active_tenants: &RefCell<HashSet<TenantId>>,
  pending_external: &RefCell<Vec<(TenantId, u8)>>,
  seen_enqueue_seq: &Cell<u64>,
) -> TriggerResult<bool> {
  match collect_local_enqueued_tenants(seen_enqueue_seq.get()) {
    LocalEnqueueDelta::UpToDate => {}
    LocalEnqueueDelta::Overflowed => return Ok(false),
    LocalEnqueueDelta::Candidates {
      head_seq,
      tenant_li,
    } => {
      {
        let active = active_tenants.borrow();
        let mut pending = pending_external.borrow_mut();
        for tid in tenant_li {
          if !active.contains(&tid) && !pending.iter().any(|&(p, _)| p == tid) {
            if pending.len() >= PENDING_EXTERNAL_CAP {
              let _ = pending.remove(0);
            }
            pending.push((tid, EXTERNAL_PROBE_TTL));
          }
        }
      }
      seen_enqueue_seq.set(head_seq);
    }
  }
  let to_probe = {
    let mut pending = pending_external.borrow_mut();
    if pending.is_empty() {
      return Ok(true);
    }
    mem::take(&mut *pending)
  };
  let mut requeue = Vec::new();
  for (idx, &(tid, ttl)) in to_probe.iter().enumerate() {
    if active_tenants.borrow().contains(&tid) {
      continue;
    }
    match tenant_has_outbox_rows(store, target_table, tid).await {
      Ok(true) => {
        active_tenants.borrow_mut().insert(tid);
      }
      Ok(false) => {
        if ttl > 1 {
          requeue.push((tid, ttl - 1));
        }
      }
      Err(err) => {
        let mut pending = pending_external.borrow_mut();
        requeue.extend_from_slice(&to_probe[idx..]);
        requeue.append(&mut *pending);
        if requeue.len() > PENDING_EXTERNAL_CAP {
          let drop_cnt = requeue.len() - PENDING_EXTERNAL_CAP;
          requeue.drain(..drop_cnt);
        }
        *pending = requeue;
        return Err(err);
      }
    }
  }
  if !requeue.is_empty() {
    let mut pending = pending_external.borrow_mut();
    for item in requeue {
      if !pending.iter().any(|&(p, _)| p == item.0) {
        if pending.len() >= PENDING_EXTERNAL_CAP {
          let _ = pending.remove(0);
        }
        pending.push(item);
      }
    }
  }
  Ok(true)
}

pub(crate) fn build_rel_engine<S: KvStore + Clone>(store: S) -> KvRelEngine<S> {
  let rel = KvRelEngine::new(store);
  rel.register_static_table(&OUTBOX_SCHEMA);
  rel.register_table(schema_to_table_meta(&OUTBOX_SCHEMA));
  rel.register_static_table(&TRIGGER_ERROR_SCHEMA);
  rel.register_table(schema_to_table_meta(&TRIGGER_ERROR_SCHEMA));
  rel
}

pub(crate) async fn discover_outbox_tenants<S: KvStore>(
  store: &S,
  target_table: TableId,
) -> TriggerResult<Vec<TenantId>> {
  let mut tenant_li = Vec::new();
  let (mut cursor, end) = rel_colocated_domain_range();
  loop {
    let range = KeyRange::forward(cursor, end.clone(), 1);
    let pair_li = store
      .scan(&range, None, None)
      .await
      .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
    let Some(pair) = pair_li.into_iter().next() else {
      break;
    };
    let decoded =
      match decode_kv_key(&pair.key).map_err(|e| TriggerErr::Store(e.to_string().into()))? {
        Some(
          DecodedKey::Row { table, shard, .. }
          | DecodedKey::Index { table, shard, .. }
          | DecodedKey::Fts { table, shard, .. },
        ) => Some((table, shard)),
        None => None,
      };
    if let Some((table, shard)) = decoded
      && shard.len() == 8
      && let Ok(raw_bytes) = <[u8; 8]>::try_from(shard)
    {
      if table.get() < target_table.get() {
        let (target_cursor, _) = rel_table_range(true, shard, target_table)
          .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
        cursor = target_cursor;
        continue;
      }
      let raw_tenant = u64::from_be_bytes(raw_bytes);
      if table == target_table
        && let Some(tid) = TenantId::new(raw_tenant)
      {
        tenant_li.push(tid);
      }
      let Some(next_tenant) = raw_tenant.checked_add(1) else {
        break;
      };
      let next_shard = ShardKey::from_u64(next_tenant);
      let (next_cursor, _) = rel_table_range(true, next_shard.as_slice(), TableId::new(0))
        .map_err(|e| TriggerErr::Store(e.to_string().into()))?;
      cursor = next_cursor;
      continue;
    }
    let mut next = pair.key;
    next.push(0);
    cursor = next;
  }
  Ok(tenant_li)
}

pub(crate) fn item_to_entry(
  item: &OutboxItem,
  claim_owner: u64,
  claim_gen: u64,
) -> TriggerResult<OutboxEntry> {
  if item.max_attempts == 0 {
    return Err(TriggerErr::InvalidRule(Box::from(
      "max_attempts must be >= 1",
    )));
  }
  let parsed = FnPath::parse_single(
    item.event.runner_tenant_id,
    &item.target_path.module,
    item.target_path.version.as_deref(),
  )
  .map_err(|e| TriggerErr::InvalidRule(format!("invalid target_path: {e}").into()))?;
  let event = &item.event;
  let envelope = OutboxEnvelope {
    origin_tenant_id: event.origin_tenant_id.get(),
    runner_tenant_id: event.runner_tenant_id.get(),
    engine_id: event.source.get(),
    source_path: event.source_path.as_ref().to_owned(),
    event_kind: event.event_kind.as_ref().to_owned(),
    commit_ts: event.ts.physical_ms,
    trace_id: event.trace_id,
    inline_payload: event.payload.clone(),
    locator: event.locator.clone().unwrap_or_default(),
    target_module: parsed.module.as_ref().to_owned(),
    target_sub_path: item.target_path.sub_path.as_ref().to_owned(),
    target_version: parsed.version.as_deref().map(str::to_owned),
    max_depth: 0,
    max_attempts: item.max_attempts,
    base_backoff_ms: item.base_backoff_ms,
    is_alert_rule: item.is_alert_rule,
  };
  Ok(
    OutboxEntry {
      next_attempt_ms: item.next_attempt_ms,
      event_id: event.event_id,
      tenant_id: event.origin_tenant_id.get(),
      rule_id: 0,
      hop_depth: event.hop_depth,
      attempt: event.attempt.max(1),
      payload: Vec::new(),
      truncated: event.truncated,
      enqueued_ms: event.ts.physical_ms,
      claim_owner,
      claim_gen,
    }
    .with_envelope(&envelope),
  )
}

pub(crate) fn entry_to_item(
  shard_tenant: TenantId,
  entry: &OutboxEntry,
) -> TriggerResult<OutboxItem> {
  if entry.tenant_id != shard_tenant.get() {
    return Err(TriggerErr::Codec(Box::from(
      "outbox row tenant_id does not match shard tenant",
    )));
  }
  let env = entry
    .decode_envelope()
    .map_err(|_| TriggerErr::Codec(Box::from("invalid outbox envelope")))?;
  let origin_tenant_id = TenantId::new(env.origin_tenant_id)
    .ok_or_else(|| TriggerErr::Codec(Box::from("zero origin_tenant_id in outbox envelope")))?;
  if origin_tenant_id != shard_tenant {
    return Err(TriggerErr::Codec(Box::from(
      "origin_tenant_id does not match shard tenant",
    )));
  }
  let runner_tenant_id = TenantId::new(env.runner_tenant_id)
    .ok_or_else(|| TriggerErr::Codec(Box::from("zero runner_tenant_id in outbox envelope")))?;
  if env.max_attempts == 0 {
    return Err(TriggerErr::Codec(Box::from(
      "zero max_attempts in outbox envelope",
    )));
  }
  if env
    .target_version
    .as_deref()
    .is_some_and(|v| v.trim().is_empty())
  {
    return Err(TriggerErr::Codec(Box::from(
      "empty target_version in outbox envelope",
    )));
  }
  let parsed = FnPath::parse_single(
    runner_tenant_id,
    &env.target_module,
    env.target_version.as_deref(),
  )
  .map_err(|e| {
    TriggerErr::Codec(format!("invalid target_module in outbox envelope: {e}").into())
  })?;
  let sub_path = if env.target_sub_path.is_empty() || env.target_sub_path == "/" {
    Box::from("/")
  } else {
    let sub = FnPath::parse_single(runner_tenant_id, &env.target_sub_path, None).map_err(|e| {
      TriggerErr::Codec(format!("invalid target_sub_path in outbox envelope: {e}").into())
    })?;
    format!("/{}", sub.module).into_boxed_str()
  };
  let locator = (!env.locator.is_empty()).then_some(env.locator);
  Ok(OutboxItem {
    event: TriggerEvent {
      event_id: entry.event_id,
      source: EngineId::new(env.engine_id),
      source_path: env.source_path.into_boxed_str(),
      event_kind: env.event_kind.into_boxed_str(),
      ts: HlcTs::new(env.commit_ts, 0),
      attempt: entry.attempt.max(1),
      payload: env.inline_payload,
      origin_tenant_id,
      runner_tenant_id,
      trace_id: env.trace_id,
      hop_depth: entry.hop_depth,
      truncated: entry.truncated,
      locator,
    },
    tenant_id: runner_tenant_id,
    target_path: FnPath {
      tenant_id: parsed.tenant_id,
      module: parsed.module,
      sub_path,
      version: parsed.version,
    },
    is_alert_rule: env.is_alert_rule,
    next_attempt_ms: entry.next_attempt_ms,
    max_attempts: env.max_attempts,
    base_backoff_ms: env.base_backoff_ms,
  })
}

pub(crate) fn decode_outbox_row(
  raw: &[u8],
  scratch: &mut RowScratch,
) -> TriggerResult<OutboxEntry> {
  decode_static_row_with::<OutboxEntry>(raw, scratch)
    .map_err(|err| TriggerErr::Codec(err.to_string().into()))
}

fn map_err_code(code: &str) -> u16 {
  match code {
    "LOOP_DEPTH_EXCEEDED" => ERR_LOOP_DEPTH_EXCEEDED,
    "TIMEOUT" => ERR_TIMEOUT,
    "EGRESS_DENIED" => ERR_EGRESS_DENIED,
    "IO" => ERR_IO,
    "HTTP_STATUS" | "HTTP_ERROR" => ERR_HTTP_STATUS,
    "BAD_RESPONSE" => ERR_BAD_RESPONSE,
    "DB_ERROR" | "STORE_ERROR" => ERR_DB_ERROR,
    "EXEC_FAILED" | "INVOCATION_FAILED" => ERR_EXEC_FAILED,
    "REJECTED" | "RULE_REJECTED" => ERR_RULE_REJECTED,
    "CRON_EXEC_FAILED" => ERR_CRON_EXEC_FAILED,
    "CRON_EXEC_TIMEOUT" => ERR_CRON_EXEC_TIMEOUT,
    "BATCH_SHORT_REPLY" => ERR_BATCH_SHORT_REPLY,
    "RETRY_EXHAUSTED" => ERR_RETRY_EXHAUSTED,
    other => {
      let span = u64::from(u16::MAX - ERR_UNMAPPED_BASE);
      ERR_UNMAPPED_BASE + (ihash::hash64(other.as_bytes()) % span) as u16
    }
  }
}

pub(crate) fn error_row_from_record_with_hop(
  rec: &ErrorRecord,
  hop_depth: u8,
) -> TriggerErrorRecord {
  TriggerErrorRecord {
    error_id: rec.event_id,
    tenant_id: rec.tenant_id.get(),
    rule_id: 0,
    event_id: rec.event_id,
    hop_depth,
    code: map_err_code(rec.err_code.as_ref()),
    message: format!(
      "{}: {} (attempt={})",
      rec.err_code, rec.err_msg, rec.attempt
    ),
    occurred_ms: rec.ts.physical_ms,
  }
}

pub(crate) fn error_row_from_record(rec: &ErrorRecord) -> TriggerErrorRecord {
  error_row_from_record_with_hop(rec, 0)
}

/// R03 `trigger_error` sink backed by [`KvRelEngine`].
#[derive(Clone)]
pub struct SysErrorSink<S> {
  rel: KvRelEngine<S>,
}

impl<S: KvStore + Clone> SysErrorSink<S> {
  /// Wraps one KV store handle used for the unified `trigger_error` table (`8`).
  pub fn new(store: S) -> Self {
    Self {
      rel: build_rel_engine(store),
    }
  }
}

impl<S: KvStore + Clone> ErrorSink for SysErrorSink<S> {
  async fn record_error(&self, rec: ErrorRecord) -> WorkerResult<()> {
    let row = error_row_from_record(&rec);
    let mut txn = self
      .rel
      .begin(
        rec.tenant_id,
        DatabaseId::new(0),
        SchemaId::new(0),
        sys_table_id::TRIGGER_ERROR,
      )
      .await
      .map_err(|e| WorkerErr::Db(e.to_string().into()))?;
    TriggerErrorRecord::put(&mut txn, &row)
      .await
      .map_err(|e| WorkerErr::Db(e.to_string().into()))?;
    txn
      .commit()
      .await
      .map(|_| ())
      .map_err(|e| WorkerErr::Db(e.to_string().into()))
  }
}
