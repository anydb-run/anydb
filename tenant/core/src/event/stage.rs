//! Transactional trigger event staging and outbox encoding over R03 tables.

use anydb_base::crypto::sha256;
use anydb_rel_sys::{
  OUTBOX_SCHEMA, OutboxEntry, OutboxEnvelope, OutboxKvRow, TRIGGER_ERROR_SCHEMA,
  TriggerErrorRecord, TriggerRuleRecord,
};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoErr, ProtoResult};
use anydb_spi_rel::{
  RelKey, RelRow, RelTable, RowBuilder, RowKeyAad, StaticHandleLayout, non_unique_index_key,
  try_encode_spi_key_col,
};
use anydb_spi_tenant::{
  AncestorPath, DEFAULT_MAX_DEPTH, EventInputRef, EventScope, HARD_MAX_DEPTH,
  MAX_INLINE_PAYLOAD_BYTE, TriggerCtx,
};
use anydb_spi_type::{Datum, EngineId, EngineMask, IndexId, KeyspaceId, TenantId};
use anydb_store::KvRelTable;

use super::filter::SourceFilter;
use crate::{
  error::{Error, Result},
  model::{
    ERR_LOOP_DEPTH_EXCEEDED, RULE_SCOPE_SELF, RULE_SCOPE_SUBTREE, TenantMeta, envelope_for_rule,
  },
  plane::{TenantPlane, now_ms},
};

const EVENT_ID_DOMAIN: &[u8] = b"anydb-outbox-event-id-v2";
const LOOP_ERROR_ID_DOMAIN: &[u8] = b"anydb-trigger-error-id-v2";
const EVENT_LOCATOR_MAGIC: [u8; 4] = *b"ELOC";
const EVENT_LOCATOR_VER: u8 = 1;

#[derive(icode::Encode, icode::Decode)]
struct EventPayloadLocator {
  magic: [u8; 4],
  version: u8,
  origin_tenant_id: u64,
  engine_id: u16,
  commit_ts: u64,
  occurrence_id: u64,
  trace_id: u64,
  source_path: String,
  event_kind: String,
  payload_len: u64,
  payload_sha256: [u8; 32],
}

impl<S: KvStore + Clone> EventEmitSpi for TenantPlane<S> {
  fn has_rules(&self, tenant_id: TenantId, engine_id: EngineId, is_sys: bool) -> bool {
    let gate = self.cached_gate(tenant_id);
    if is_sys {
      gate.has_local_rule_mask.contains(engine_id) || gate.has_subtree_sys_rule
    } else {
      gate.has_local_rule_mask.contains(engine_id)
    }
  }

  fn stage_in_txn<T: EventTxnSink>(
    &self,
    sink: &mut T,
    ctx: &TriggerCtx,
    req: &EventStageReq<'_>,
  ) -> ProtoResult<usize> {
    let origin = req.origin_tenant_id;
    let Some(meta) = self.cached_tenant(origin) else {
      return Err(ProtoErr::EmitFailed(Box::from(
        "tenant metadata cache not prepared",
      )));
    };
    let path = meta.ancestor_path().map_err(|err| {
      ProtoErr::InvalidConfig(format!("corrupted tenant ancestor_path: {err}").into())
    })?;
    if path.tenant_id() != origin {
      return Err(ProtoErr::InvalidConfig(Box::from(
        "corrupted tenant ancestor_path tail",
      )));
    }
    let is_sys = req.input.engine_id.get() == EngineId::SYS.get();
    if !self.has_rules(origin, req.input.engine_id, is_sys) {
      return Ok(0);
    }
    let target = StageTarget {
      origin_tenant_id: req.origin_tenant_id,
      occurred_ms: req.occurred_ms,
      occurrence_id: req.occurrence_id,
      input: req.input,
    };
    self.stage_with_path(sink, ctx, &target, &path, true)
  }
}

struct StageTarget<'a> {
  origin_tenant_id: TenantId,
  occurred_ms: u64,
  occurrence_id: u64,
  input: EventInputRef<'a>,
}

impl<S: KvStore + Clone> TenantPlane<S> {
  fn stage_with_path<T: EventTxnSink>(
    &self,
    sink: &mut T,
    ctx: &TriggerCtx,
    target: &StageTarget<'_>,
    path: &AncestorPath,
    check_origin_rules: bool,
  ) -> ProtoResult<usize> {
    let origin = target.origin_tenant_id;
    let is_sys = target.input.engine_id.get() == EngineId::SYS.get();
    let mut staged = 0usize;
    let rule_cache = self.rule_cache.borrow();
    for owner in path.as_slice().iter().copied().rev() {
      if !check_origin_rules && owner == origin {
        continue;
      }
      let Some(entry) = rule_cache.peek(owner.get()) else {
        return Err(ProtoErr::EmitFailed(
          format!("ancestor {} trigger rule cache not prepared", owner.get()).into(),
        ));
      };
      for rule in &entry.rules {
        if !rule.enabled || !rule_applies(rule, path, owner, target.input, is_sys) {
          continue;
        }
        let Some(next_ctx) = ctx.next(rule_depth(rule)) else {
          stage_loop_error(sink, origin, rule, target.occurrence_id, ctx)?;
          continue;
        };
        let event_id = event_id_of(
          rule,
          target.input,
          target.occurred_ms,
          target.occurrence_id,
          next_ctx,
        );
        let env = envelope_for_rule(
          origin,
          owner,
          target.input.engine_id,
          target.input,
          next_ctx,
          target.occurred_ms,
        );
        // External linkage: `model::envelope_for_rule` and `spi/proto::EventInputRef` are
        // outside our owned files (`model.rs` locked by w4h), so `stage.rs` replaces any
        // legacy hash64 locator with a canonical SHA-256 coordinate frame here.
        let locator = if env.truncated {
          encode_truncated_locator(
            origin,
            target.input,
            target.occurred_ms,
            target.occurrence_id,
            next_ctx.trace_id,
          )
        } else {
          Vec::new()
        };
        let target_module = rule.target_path.clone();
        let envelope = OutboxEnvelope {
          runner_tenant_id: owner.get(),
          engine_id: env.engine_id.get(),
          source_path: env.source_path,
          event_kind: env.event_kind,
          trace_id: env.trace_id,
          inline_payload: env.inline_payload,
          locator,
          target_module,
          target_sub_path: String::from("/"),
          target_version: None,
          max_depth: rule.max_depth,
          max_attempts: rule.max_attempts,
          base_backoff_ms: rule.base_backoff_ms,
          is_alert_rule: rule.is_alert_rule,
        };
        let entry = OutboxEntry {
          next_attempt_ms: target.occurred_ms,
          event_id,
          tenant_id: origin.get(),
          rule_id: rule.rule_id,
          hop_depth: env.hop_depth,
          attempt: 1,
          payload: Vec::new(),
          truncated: env.truncated,
          enqueued_ms: target.occurred_ms,
          claim_owner: 0,
          claim_gen: 0,
        }
        .with_envelope(&envelope);
        let (key, val) = encode_outbox_row(origin, &entry)?;
        sink.put(key, val)?;
        staged += 1;
      }
    }
    Ok(staged)
  }
}

/// Encodes one tenant-shard outbox row using the R03 `KvRelTable` key and `SROW` layout.
pub fn encode_outbox_row(origin: TenantId, entry: &OutboxEntry) -> ProtoResult<OutboxKvRow> {
  let table = KvRelTable::new(OUTBOX_SCHEMA.to_table_meta());
  anydb_rel_sys::encode_outbox_row_with(&table, origin, entry)
    .map_err(|err| ProtoErr::EmitFailed(err.to_string().into()))
}

struct KvTxnEventSink<'a, T> {
  txn: &'a mut T,
}

impl<T: KvTxn> EventTxnSink for KvTxnEventSink<'_, T> {
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> ProtoResult<()> {
    self
      .txn
      .put(key, value)
      .map_err(|err| ProtoErr::EmitFailed(err.to_string().into()))
  }
}

pub(crate) fn stage_tenant_created_in_txn<S: KvStore + Clone, T: KvTxn>(
  plane: &TenantPlane<S>,
  txn: &mut T,
  meta: &TenantMeta,
  path: &AncestorPath,
) -> Result<usize> {
  let Some(parent_id) = path.parent_id() else {
    return Ok(0);
  };
  if !plane.cached_gate(parent_id).needs_subtree_sys_rules() {
    return Ok(0);
  }
  let origin = TenantId::new(meta.tenant_id).ok_or(Error::InvalidRow("zero tenant id"))?;
  let ctx = TriggerCtx::new(meta.tenant_id);
  let target = StageTarget {
    origin_tenant_id: origin,
    occurred_ms: meta.created_ms,
    occurrence_id: meta.tenant_id,
    input: EventInputRef {
      engine_id: EngineId::SYS,
      source_path: "sys/tenant",
      event_kind: "create",
      payload: meta.name.as_bytes(),
    },
  };
  let mut sink = KvTxnEventSink { txn };
  plane
    .stage_with_path(&mut sink, &ctx, &target, path, false)
    .map_err(|err| {
      Error::InvalidRow(if matches!(err, ProtoErr::EmitFailed(_)) {
        "trigger emit failed"
      } else {
        "trigger stage failed"
      })
    })
}

fn rule_applies(
  rule: &TriggerRuleRecord,
  path: &AncestorPath,
  owner: TenantId,
  input: EventInputRef<'_>,
  is_sys: bool,
) -> bool {
  if rule.engine_mask
    & EngineMask::one(input.engine_id)
      .unwrap_or(EngineMask::EMPTY)
      .raw()
    == 0
  {
    return false;
  }
  let origin = path.tenant_id();
  if rule.is_alert_rule && owner == origin && input.source_path == "sys/trigger_error" {
    return false;
  }
  let scope = match rule.scope {
    RULE_SCOPE_SELF => EventScope::SelfOnly,
    RULE_SCOPE_SUBTREE => EventScope::Subtree,
    _ => return false,
  };
  if !path.allows_event_scope(scope, owner, is_sys) {
    return false;
  }
  let Ok(filter) = SourceFilter::parse_persisted(&rule.source_prefix) else {
    return false;
  };
  filter.matches(input.engine_id, input.source_path, input.event_kind)
}

fn rule_depth(rule: &TriggerRuleRecord) -> u8 {
  let configured = if rule.max_depth == 0 {
    DEFAULT_MAX_DEPTH
  } else {
    rule.max_depth
  };
  configured.min(HARD_MAX_DEPTH)
}

fn push_framed_bytes(dst: &mut Vec<u8>, bytes: &[u8]) {
  let mut len = u32::MAX;
  if let Ok(v) = u32::try_from(bytes.len()) {
    len = v;
  }
  dst.extend_from_slice(&len.to_le_bytes());
  dst.extend_from_slice(bytes);
}

fn encode_truncated_locator(
  origin: TenantId,
  input: EventInputRef<'_>,
  commit_ts: u64,
  occurrence_id: u64,
  trace_id: u64,
) -> Vec<u8> {
  let mut payload_len = u64::MAX;
  if let Ok(v) = u64::try_from(input.payload.len()) {
    payload_len = v;
  }
  let loc = EventPayloadLocator {
    magic: EVENT_LOCATOR_MAGIC,
    version: EVENT_LOCATOR_VER,
    origin_tenant_id: origin.get(),
    engine_id: input.engine_id.get(),
    commit_ts,
    occurrence_id,
    trace_id,
    source_path: input.source_path.to_owned(),
    event_kind: input.event_kind.to_owned(),
    payload_len,
    payload_sha256: sha256(input.payload),
  };
  let encoded = icode::encode(&loc);
  if encoded.len() <= MAX_INLINE_PAYLOAD_BYTE {
    return encoded;
  }
  let compact = EventPayloadLocator {
    source_path: String::new(),
    event_kind: String::new(),
    ..loc
  };
  icode::encode(&compact)
}

// External linkage: `rel/engine/sys` `OutboxEntry.event_id` is `u64` and
// `spi/proto` `EventEmitSpi::stage_in_txn` is synchronous, so synchronous staging
// derives a length-prefixed SHA-256 64-bit key without unescaped `\0` delimiters.
fn event_id_of(
  rule: &TriggerRuleRecord,
  input: EventInputRef<'_>,
  commit_ts: u64,
  occurrence_id: u64,
  ctx: TriggerCtx,
) -> u64 {
  let mut buf = Vec::with_capacity(
    EVENT_ID_DOMAIN.len() + 41 + input.source_path.len() + input.event_kind.len(),
  );
  buf.extend_from_slice(EVENT_ID_DOMAIN);
  buf.extend_from_slice(&rule.rule_id.to_le_bytes());
  buf.extend_from_slice(&commit_ts.to_le_bytes());
  buf.extend_from_slice(&occurrence_id.to_le_bytes());
  buf.extend_from_slice(&ctx.trace_id.to_le_bytes());
  buf.push(ctx.hop_depth);
  push_framed_bytes(&mut buf, input.source_path.as_bytes());
  push_framed_bytes(&mut buf, input.event_kind.as_bytes());
  let digest = sha256(&buf);
  u64::from_be_bytes([
    digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
  ])
  .max(1)
}

fn stage_loop_error<T: EventTxnSink>(
  sink: &mut T,
  origin: TenantId,
  rule: &TriggerRuleRecord,
  occurrence_id: u64,
  ctx: &TriggerCtx,
) -> ProtoResult<()> {
  let occurred_ms = now_ms();
  let mut hash_buf = Vec::with_capacity(LOOP_ERROR_ID_DOMAIN.len() + 41);
  hash_buf.extend_from_slice(LOOP_ERROR_ID_DOMAIN);
  hash_buf.extend_from_slice(&origin.get().to_le_bytes());
  hash_buf.extend_from_slice(&rule.rule_id.to_le_bytes());
  hash_buf.extend_from_slice(&occurrence_id.to_le_bytes());
  hash_buf.extend_from_slice(&ctx.trace_id.to_le_bytes());
  hash_buf.push(ctx.hop_depth);
  hash_buf.extend_from_slice(&occurred_ms.to_le_bytes());
  let digest = sha256(&hash_buf);
  let error_id = u64::from_be_bytes([
    digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
  ])
  .max(1);
  let rec = TriggerErrorRecord {
    error_id,
    tenant_id: origin.get(),
    rule_id: rule.rule_id,
    event_id: ctx.trace_id,
    hop_depth: ctx.hop_depth,
    code: ERR_LOOP_DEPTH_EXCEEDED,
    message: String::from("LOOP_DEPTH_EXCEEDED"),
    occurred_ms,
  };
  let table = KvRelTable::new(TRIGGER_ERROR_SCHEMA.to_table_meta());
  let key_parts = rec.key();
  let handle = key_parts.to_handle();
  let shard = key_parts.shard_key();
  let key = table
    .row_key(&shard, &handle)
    .map_err(|err| ProtoErr::EmitFailed(err.to_string().into()))?
    .into_vec();
  let mut val = Vec::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), &key);
  let mut builder = RowBuilder::new_with_aad(&mut val, aad);
  rec
    .encode(&mut builder)
    .map_err(|err| ProtoErr::EmitFailed(err.to_string().into()))?;
  sink.put(key, val)?;

  // Maintain secondary index `idx_trigger_error_tenant_occurred` so
  // `list_trigger_errors` retrieves staged loop errors via reverse index scan.
  let mut idx_bytes = Vec::new();
  try_encode_spi_key_col(
    &[Datum::Uint8(rec.tenant_id), Datum::Uint8(rec.occurred_ms)],
    &mut idx_bytes,
  )
  .map_err(|err| ProtoErr::EmitFailed(err.to_string().into()))?;
  let fixed8 = matches!(TRIGGER_ERROR_SCHEMA.handle, StaticHandleLayout::IntPk(_));
  let idx_key = non_unique_index_key(
    true,
    shard.as_slice(),
    TRIGGER_ERROR_SCHEMA.table_id,
    IndexId::new(1),
    fixed8,
    (&idx_bytes, handle.as_slice()),
  )
  .map_err(|err| ProtoErr::EmitFailed(err.to_string().into()))?
  .into_vec();
  sink.put(idx_key, Vec::new())
}
