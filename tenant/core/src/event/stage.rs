//! Transactional trigger event staging and outbox encoding over R03 tables.

use anydb_rel_sys::{
  OUTBOX_SCHEMA, OutboxEntry, OutboxEnvelope, TRIGGER_ERROR_SCHEMA, TriggerErrorRecord,
  TriggerRuleRecord,
};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoErr, ProtoResult};
use anydb_spi_rel::{RelKey, RelRow, RelTable, RowBuilder};
use anydb_spi_tenant::{
  AncestorPath, DEFAULT_MAX_DEPTH, EventInput, EventScope, HARD_MAX_DEPTH, TriggerCtx,
};
use anydb_spi_type::{EngineId, EngineMask, TenantId};
use anydb_store::KvRelTable;

use crate::{
  error::{Error, Result},
  key::schema_to_table_meta,
  model::{
    ERR_LOOP_DEPTH_EXCEEDED, RULE_SCOPE_SELF, RULE_SCOPE_SUBTREE, TenantMeta, envelope_for_rule,
  },
  plane::{TenantPlane, now_ms},
};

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
    self.stage_with_path(sink, ctx, req, &path, true)
  }
}

impl<S: KvStore + Clone> TenantPlane<S> {
  fn stage_with_path<T: EventTxnSink>(
    &self,
    sink: &mut T,
    ctx: &TriggerCtx,
    req: &EventStageReq<'_>,
    path: &AncestorPath,
    check_origin_rules: bool,
  ) -> ProtoResult<usize> {
    let origin = req.origin_tenant_id;
    let is_sys = req.input.engine_id.get() == EngineId::SYS.get();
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
        if !rule.enabled || !rule_applies(rule, path, owner, req.input, is_sys) {
          continue;
        }
        let Some(next_ctx) = ctx.next(rule_depth(rule)) else {
          stage_loop_error(sink, origin, rule, ctx)?;
          continue;
        };
        let event_id = event_id_of(
          rule,
          req.input,
          req.occurred_ms,
          req.occurrence_id,
          next_ctx,
        );
        let env = envelope_for_rule(
          origin,
          owner,
          req.input.engine_id,
          req.input,
          next_ctx,
          req.occurred_ms,
        );
        let target_module = rule.target_path.clone();
        let envelope = OutboxEnvelope {
          origin_tenant_id: origin.get(),
          runner_tenant_id: owner.get(),
          engine_id: env.engine_id.get(),
          source_path: env.source_path,
          event_kind: env.event_kind,
          commit_ts: env.commit_ts,
          trace_id: env.trace_id,
          inline_payload: env.inline_payload,
          locator: env.locator.unwrap_or_default(),
          target_module,
          target_sub_path: String::from("/"),
          target_version: None,
          max_depth: rule.max_depth,
          max_attempts: rule.max_attempts,
          base_backoff_ms: rule.base_backoff_ms,
          is_alert_rule: rule.event_mask != 0,
        };
        let entry = OutboxEntry {
          next_attempt_ms: req.occurred_ms,
          event_id,
          tenant_id: origin.get(),
          rule_id: rule.rule_id,
          hop_depth: env.hop_depth,
          attempt: 1,
          payload: Vec::new(),
          truncated: env.truncated,
          enqueued_ms: req.occurred_ms,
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

/// Encoded `(kv_key, srow_bytes)` pair for an outbox entry.
pub type OutboxKvRow = (Vec<u8>, Vec<u8>);

/// Encodes one tenant-shard outbox row using the R03 `KvRelTable` key and `SROW` layout.
pub fn encode_outbox_row(origin: TenantId, entry: &OutboxEntry) -> ProtoResult<OutboxKvRow> {
  let table = KvRelTable::new(schema_to_table_meta(&OUTBOX_SCHEMA));
  let mut key_parts = entry.key();
  key_parts.tenant_id = origin.get();
  let shard = key_parts.shard_key();
  let handle = key_parts.to_handle();
  let key = table
    .row_key(&shard, &handle)
    .map_err(|err| ProtoErr::EmitFailed(err.to_string().into()))?
    .into_vec();
  let mut val = Vec::new();
  let mut builder = RowBuilder::new(&mut val);
  entry
    .encode(&mut builder)
    .map_err(|err| ProtoErr::EmitFailed(err.to_string().into()))?;
  Ok((key, val))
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

  fn delete(&mut self, key: Vec<u8>) -> ProtoResult<()> {
    self
      .txn
      .delete(key)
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
  let input = EventInput {
    engine_id: EngineId::SYS,
    source_path: String::from("sys/tenant"),
    event_kind: String::from("create"),
    payload: meta.name.as_bytes().to_vec(),
  };
  let req = EventStageReq {
    origin_tenant_id: origin,
    occurred_ms: meta.created_ms,
    occurrence_id: meta.tenant_id,
    input: &input,
  };
  let mut sink = KvTxnEventSink { txn };
  plane
    .stage_with_path(&mut sink, &ctx, &req, path, false)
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
  input: &EventInput,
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
  if rule.event_mask != 0 && owner == origin && input.source_path == "sys/trigger_error" {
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
  pattern_matches(&rule.source_prefix, &input.source_path, &input.event_kind)
}

fn pattern_matches(pattern: &str, source_path: &str, event_kind: &str) -> bool {
  let (path_pat, kind_pat) = match pattern.split_once('#') {
    Some((path, kind)) => (path, Some(kind)),
    None => (pattern, None),
  };
  if let Some(kind) = kind_pat
    && kind != "*"
    && !kind.eq_ignore_ascii_case(event_kind)
  {
    return false;
  }
  if path_pat == "*" || path_pat == source_path {
    return true;
  }
  match path_pat.strip_suffix('*') {
    Some(prefix) => source_path.starts_with(prefix),
    None => false,
  }
}

fn rule_depth(rule: &TriggerRuleRecord) -> u8 {
  let configured = if rule.max_depth == 0 {
    DEFAULT_MAX_DEPTH
  } else {
    rule.max_depth
  };
  configured.min(HARD_MAX_DEPTH)
}

fn event_id_of(
  rule: &TriggerRuleRecord,
  input: &EventInput,
  commit_ts: u64,
  occurrence_id: u64,
  ctx: TriggerCtx,
) -> u64 {
  let mut buf = Vec::with_capacity(40 + input.source_path.len() + input.event_kind.len());
  buf.extend_from_slice(&rule.rule_id.to_be_bytes());
  buf.extend_from_slice(&commit_ts.to_be_bytes());
  buf.extend_from_slice(&occurrence_id.to_be_bytes());
  buf.extend_from_slice(&ctx.trace_id.to_be_bytes());
  buf.push(ctx.hop_depth);
  buf.extend_from_slice(input.source_path.as_bytes());
  buf.push(0);
  buf.extend_from_slice(input.event_kind.as_bytes());
  ihash::hash64(&buf).max(1)
}

fn stage_loop_error<T: EventTxnSink>(
  sink: &mut T,
  origin: TenantId,
  rule: &TriggerRuleRecord,
  ctx: &TriggerCtx,
) -> ProtoResult<()> {
  let occurred_ms = now_ms();
  let mut hash_buf = Vec::with_capacity(25);
  hash_buf.extend_from_slice(&rule.rule_id.to_be_bytes());
  hash_buf.extend_from_slice(&ctx.trace_id.to_be_bytes());
  hash_buf.push(ctx.hop_depth);
  hash_buf.extend_from_slice(&occurred_ms.to_be_bytes());
  let error_id = ihash::hash64(&hash_buf).max(1);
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
  let table = KvRelTable::new(schema_to_table_meta(&TRIGGER_ERROR_SCHEMA));
  let key_parts = rec.key();
  let key = table
    .row_key(&key_parts.shard_key(), &key_parts.to_handle())
    .map_err(|err| ProtoErr::EmitFailed(err.to_string().into()))?
    .into_vec();
  let mut val = Vec::new();
  let mut builder = RowBuilder::new(&mut val);
  rec
    .encode(&mut builder)
    .map_err(|err| ProtoErr::EmitFailed(err.to_string().into()))?;
  sink.put(key, val)
}
