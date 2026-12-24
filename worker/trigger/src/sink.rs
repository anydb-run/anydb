//! Codec helpers and R03 `trigger_error` sink for the trigger outbox.

use std::borrow::Cow;

use anydb_rel_sys::{
  OUTBOX_SCHEMA, OutboxEntry, OutboxEnvelope, TRIGGER_ERROR_SCHEMA, TriggerErrorRecord,
};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  ColumnMeta, IndexMeta, RelStaticTable, RelTxn, TableMeta, TableSchema, decode_static_row_with,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{
  DatabaseId, EngineId, OrgId, RowScratch, SchemaId, SchemaVer, TenantId,
};
use anydb_spi_worker::{ErrorRecord, ErrorSink, FnPath, TriggerEvent, WorkerErr, WorkerResult};
use anydb_store::KvRelEngine;
use hlc_clock::HlcTs;

use crate::{
  error::{TriggerErr, TriggerResult},
  outbox::OutboxItem,
};

const ERR_LOOP_DEPTH_EXCEEDED: u16 = 1001;

pub(crate) fn schema_to_table_meta(schema: &TableSchema) -> TableMeta {
  let column_li = schema
    .col_li
    .iter()
    .map(|col| {
      let mut meta = ColumnMeta::new(col.col_id, Cow::Borrowed(col.name), col.ty);
      meta.not_null = col.not_null;
      meta
    })
    .collect();
  let index_li = schema
    .index_li
    .iter()
    .map(|idx| {
      IndexMeta::new(idx.index_id, idx.name, idx.key_col_li.to_vec()).with_unique(idx.unique)
    })
    .collect();
  TableMeta {
    org_id: OrgId::new(0),
    db_id: DatabaseId::new(0),
    schema_id: SchemaId::new(0),
    table_id: schema.table_id,
    name: schema.name.to_owned(),
    kind: schema.kind,
    version: SchemaVer::new(1),
    handle: schema.handle.to_handle_layout(),
    shard_by: schema.shard_by.to_vec(),
    colocation_group: None,
    column_li,
    index_li,
    partition: None,
    rls: false,
    force_rls: false,
  }
}

pub(crate) fn build_rel_engine<S: KvStore + Clone>(store: S) -> KvRelEngine<S> {
  let rel = KvRelEngine::new(store);
  rel.register_static_table(&OUTBOX_SCHEMA);
  rel.register_table(schema_to_table_meta(&OUTBOX_SCHEMA));
  rel.register_static_table(&TRIGGER_ERROR_SCHEMA);
  rel.register_table(schema_to_table_meta(&TRIGGER_ERROR_SCHEMA));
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
  if code == "LOOP_DEPTH_EXCEEDED" {
    return ERR_LOOP_DEPTH_EXCEEDED;
  }
  let raw = ihash::hash64(code.as_bytes()) as u16;
  if raw == 0 { 1 } else { raw }
}

pub(crate) fn error_row_from_record(rec: &ErrorRecord) -> TriggerErrorRecord {
  TriggerErrorRecord {
    error_id: rec.event_id,
    tenant_id: rec.tenant_id.get(),
    rule_id: 0,
    event_id: rec.event_id,
    hop_depth: rec.attempt.min(u32::from(u8::MAX)) as u8,
    code: map_err_code(rec.err_code.as_ref()),
    message: format!("{}: {}", rec.err_code, rec.err_msg),
    occurred_ms: rec.ts.physical_ms,
  }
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
