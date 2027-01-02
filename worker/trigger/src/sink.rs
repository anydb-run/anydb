//! Codec helpers and R03 `trigger_error` sink for the trigger outbox.

use std::{cmp::Ordering, collections::BinaryHeap};

use anydb_rel_sys::{
  ActiveTenantHub, OUTBOX_SCHEMA, OutboxEntry, OutboxEnvelope, TRIGGER_ERROR_SCHEMA,
  TriggerErrorRecord, TriggerErrorRecordKey,
};
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_rel::{
  RelErr, RelStaticTable, RelTxn, RowBatch, ShardKey, decode_static_row_with_aad,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{
  DatabaseId, EngineId, KeyspaceId, RowKeyAad, RowScratch, SchemaId, TableId, TenantId,
};
use anydb_spi_worker::{ErrorRecord, ErrorSink, FnPath, TriggerEvent, WorkerErr, WorkerResult};
use anydb_store::{KvRelEngine, KvRelTxn, rel_table_range};
use hlc_clock::HlcTs;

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
const ERR_CODE_UNKNOWN: u16 = 1999;

#[derive(Eq, PartialEq)]
pub(crate) struct ReadyCandidate {
  pub(crate) next_attempt_ms: u64,
  pub(crate) event_id: u64,
  pub(crate) tenant_id: TenantId,
  pub(crate) aad_key: Vec<u8>,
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

/// Explicit per-store shared active-tenant discovery cache for coordinating multiple
/// outbox handles on the same core without global per-thread state.
pub type OutboxTenantHub = ActiveTenantHub;

/// Builds a [`KvRelEngine`] pre-registered with `outbox` and `trigger_error` schemas.
pub fn build_rel_engine<S: KvStore + Clone>(store: S) -> KvRelEngine<S> {
  let rel = KvRelEngine::new(store);
  rel.register_static_table(&OUTBOX_SCHEMA);
  rel.register_table(OUTBOX_SCHEMA.to_table_meta());
  rel.register_static_table(&TRIGGER_ERROR_SCHEMA);
  rel.register_table(TRIGGER_ERROR_SCHEMA.to_table_meta());
  rel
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
    runner_tenant_id: event.runner_tenant_id.get(),
    engine_id: event.source.get(),
    source_path: event.source_path.as_ref().to_owned(),
    event_kind: event.event_kind.as_ref().to_owned(),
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
  let origin_tenant_id = shard_tenant;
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
      ts: HlcTs::new(entry.enqueued_ms, 0),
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
  aad_key: &[u8],
  raw: &[u8],
  scratch: &mut RowScratch,
) -> TriggerResult<OutboxEntry> {
  let aad = RowKeyAad::new(KeyspaceId::default(), aad_key);
  decode_static_row_with_aad::<OutboxEntry>(raw, scratch, aad)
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
    _ => ERR_CODE_UNKNOWN,
  }
}

const MAX_ERROR_ID_PROBE: u64 = 1024;

/// Derives a deterministic, source-tagged `trigger_error.error_id` so cron and
/// trigger errors or distinct timestamps/attempts do not collide on `event_id`.
#[must_use]
pub fn derive_error_id(rec: &ErrorRecord, rule_id: u64, hop_depth: u8) -> u64 {
  let source_tag = if rec.err_code.starts_with("CRON_") {
    b"cron"
  } else {
    b"trig"
  };
  let mut buf = [0_u8; 4 + 8 * 5 + 4 + 1];
  buf[..4].copy_from_slice(source_tag);
  buf[4..12].copy_from_slice(&rec.tenant_id.get().to_le_bytes());
  buf[12..20].copy_from_slice(&rec.event_id.to_le_bytes());
  buf[20..28].copy_from_slice(&rule_id.to_le_bytes());
  buf[28..36].copy_from_slice(&rec.ts.physical_ms.to_le_bytes());
  buf[36..44].copy_from_slice(&u64::from(rec.ts.logical).to_le_bytes());
  buf[44..48].copy_from_slice(&rec.attempt.to_le_bytes());
  buf[48] = hop_depth;
  ihash::hash64(&buf).max(1)
}

pub(crate) async fn resolve_unique_error_row<S: KvStore + Clone>(
  txn: &KvRelTxn<S>,
  rec: &ErrorRecord,
  rule_id: u64,
  hop_depth: u8,
) -> Result<TriggerErrorRecord, RelErr> {
  let base_id = derive_error_id(rec, rule_id, hop_depth);
  let mut error_id = base_id.wrapping_add(MAX_ERROR_ID_PROBE).max(1);
  for offset in 0..MAX_ERROR_ID_PROBE {
    let candidate = base_id.wrapping_add(offset).max(1);
    let occupied = TriggerErrorRecord::get(
      txn,
      &TriggerErrorRecordKey {
        tenant_id: rec.tenant_id.get(),
        error_id: candidate,
      },
    )
    .await?;
    if occupied.is_none() {
      error_id = candidate;
      break;
    }
  }
  Ok(TriggerErrorRecord {
    error_id,
    tenant_id: rec.tenant_id.get(),
    rule_id,
    event_id: rec.event_id,
    hop_depth,
    code: map_err_code(rec.err_code.as_ref()),
    message: format!(
      "{}: {} (attempt={})",
      rec.err_code, rec.err_msg, rec.attempt
    ),
    occurred_ms: rec.ts.physical_ms,
  })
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
    let row = resolve_unique_error_row(&txn, &rec, 0, 0)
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
