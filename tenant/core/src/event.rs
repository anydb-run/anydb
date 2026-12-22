//! Trigger rules, loop-depth breaker and tenant-shard transactional outbox.

use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_sys_table::{PutReq, StoredValue, ValueVer, WritePolicy, encode_stored, tenant_row_key};
use anydb_spi_type::{EngineId, TenantId};
use anydb_spi_tenant::{AuthSession, DEFAULT_MAX_DEPTH, EventEmitSpi, EventInput, EventScope, EventStageReq, EventTxnSink, HARD_MAX_DEPTH, SysScanReq, TriggerCtx, sys_table_id};

use crate::{
  error::{Error, Result},
  key::{outbox_key, trigger_error_pk, trigger_rule_pk},
  model::{
    ERR_LOOP_DEPTH_EXCEEDED, OutboxEntry, RULE_SCOPE_SELF, RULE_SCOPE_SUBTREE, TriggerErrorRecord,
    TriggerRuleRecord, envelope_for_rule,
  },
  plane::{TenantPlane, now_ms},
};

/// Input used when registering one trigger rule.
pub struct RuleArgs<'a> {
  /// Calling authenticated session.
  pub caller: &'a AuthSession,
  /// Rule visibility scope.
  pub scope: EventScope,
  /// Target engine.
  pub engine_id: EngineId,
  /// Canonical source path pattern.
  pub source_pattern: &'a str,
  /// Worker function path.
  pub target_fn_path: &'a str,
  /// Maximum retry count.
  pub max_retry: u32,
  /// Base backoff milliseconds.
  pub base_backoff_ms: u64,
  /// Maximum causal hop depth; `0` selects the default.
  pub max_depth: u8,
  /// Whether this is an error alert rule.
  pub is_alert_rule: bool,
}

impl<S: KvStore + Clone> TenantPlane<S> {
  /// Warms tenant metadata, trigger rules and gate cache on this core.
  pub async fn prepare_tenant(&self, tenant_id: TenantId) -> Result<()> {
    let _ = self.load_tenant(tenant_id).await?.ok_or(Error::NotFound)?;
    let _ = self.load_rules(tenant_id).await?;
    let _ = self.ensure_gate_slot(tenant_id).await?;
    Ok(())
  }

  /// Loads all trigger rules of one owner tenant into the per-core cache.
  pub async fn load_rules(&self, tenant_id: TenantId) -> Result<Vec<TriggerRuleRecord>> {
    let mut req = SysScanReq::new(sys_table_id::TRIGGER_RULE, tenant_id);
    req.limit = 1024;
    let mut cursor = self.rules.scan(self.store.clone(), req).await?;
    let mut out = Vec::new();
    while let Some(row) = cursor.next_row().await? {
      let stored = anydb_sys_table::decode_stored(&row.value)
        .map_err(|_| Error::InvalidRow("rule value decode"))?;
      let record: TriggerRuleRecord =
        icode::decode(&stored.payload).map_err(|_| Error::InvalidRow("rule decode"))?;
      out.push(record);
    }
    self
      .rule_cache
      .borrow_mut()
      .insert(tenant_id.get(), out.clone());
    Ok(out)
  }

  /// Registers one trigger rule and updates its owner gate bits.
  pub async fn register_rule(&self, args: &RuleArgs<'_>) -> Result<TriggerRuleRecord> {
    let scope_raw = match args.scope {
      EventScope::SelfOnly => RULE_SCOPE_SELF,
      EventScope::Subtree => RULE_SCOPE_SUBTREE,
    };
    if args.scope == EventScope::Subtree && args.engine_id.get() != EngineId::SYS.get() {
      return Err(Error::Spi(anydb_spi_tenant::Error::PermissionDenied));
    }
    let owner = args.caller.tenant_id;
    let Some(meta) = self.load_tenant(owner).await? else {
      return Err(Error::NotFound);
    };
    if !meta.managed_by(args.caller.tenant_id) {
      return Err(Error::PermissionDenied);
    }
    let rule_id = self.alloc_global(b"rule_id").await?;
    let record = TriggerRuleRecord {
      rule_id,
      tenant_id: owner.get(),
      scope: scope_raw,
      engine_id: args.engine_id.get(),
      source_pattern: args.source_pattern.to_owned(),
      target_fn_path: args.target_fn_path.to_owned(),
      max_retry: args.max_retry,
      base_backoff_ms: args.base_backoff_ms,
      max_depth: args.max_depth,
      is_alert_rule: args.is_alert_rule,
      enabled: true,
      created_ms: now_ms(),
    };
    let payload = icode::encode(&record);
    self
      .rules
      .put(
        &self.store,
        PutReq {
          tenant_id: owner,
          primary_key: trigger_rule_pk(rule_id),
          payload,
          index_li: Vec::new(),
          policy: WritePolicy::CreateOnly,
        },
      )
      .await?;
    let _ = self.load_rules(owner).await?;
    self.refresh_rule_flags(owner).await?;
    Ok(record)
  }

  /// Enables or disables one trigger rule and refreshes its owner gate bits.
  pub async fn set_rule_enabled(
    &self,
    owner: TenantId,
    rule_id: u64,
    enabled: bool,
  ) -> Result<TriggerRuleRecord> {
    let Some(raw) = self
      .rules
      .get(&self.store, owner, &trigger_rule_pk(rule_id))
      .await?
    else {
      return Err(Error::NotFound);
    };
    let mut record: TriggerRuleRecord =
      icode::decode(&raw).map_err(|_| Error::InvalidRow("rule decode"))?;
    record.enabled = enabled;
    let payload = icode::encode(&record);
    self
      .rules
      .put(
        &self.store,
        PutReq {
          tenant_id: owner,
          primary_key: trigger_rule_pk(rule_id),
          payload,
          index_li: Vec::new(),
          policy: WritePolicy::Upsert,
        },
      )
      .await?;
    self.refresh_rule_flags(owner).await?;
    Ok(record)
  }

  /// Removes one trigger rule from its owner tenant.
  pub async fn remove_rule(&self, owner: TenantId, rule_id: u64) -> Result<bool> {
    let deleted = self
      .rules
      .delete(&self.store, owner, &trigger_rule_pk(rule_id))
      .await?;
    let _ = self.load_rules(owner).await?;
    self.refresh_rule_flags(owner).await?;
    Ok(deleted)
  }

  /// Recomputes local rule mask and subtree sys-rule bit with one metadata Put.
  pub async fn refresh_rule_flags(&self, owner: TenantId) -> Result<()> {
    let rule_li = self.load_rules(owner).await?;
    let mut mask = anydb_spi_type::EngineMask::EMPTY;
    let mut subtree_sys = false;
    for rule in rule_li.iter().filter(|rule| rule.enabled) {
      mask.insert(EngineId::new(rule.engine_id));
      if rule.scope == RULE_SCOPE_SUBTREE && rule.engine_id == EngineId::SYS.get() {
        subtree_sys = true;
      }
    }
    let Some(mut meta) = self.load_tenant(owner).await? else {
      return Err(Error::NotFound);
    };
    meta.has_local_rule_mask = mask.raw();
    meta.has_subtree_sys_rule = subtree_sys;
    meta.epoch = meta.epoch.saturating_add(1);
    meta.updated_ms = now_ms();
    self.put_tenant_meta(&meta, WritePolicy::Upsert).await?;
    self.ensure_gate_slot(owner).await?;
    Ok(())
  }
}

impl<S: KvStore + Clone> EventEmitSpi for TenantPlane<S> {
  type Err = Error;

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
  ) -> Result<usize> {
    let origin = req.origin_tenant_id;
    let is_sys = req.input.engine_id.get() == EngineId::SYS.get();
    if !self.has_rules(origin, req.input.engine_id, is_sys) {
      return Ok(0);
    }
    let owner_li = self.tenant_ancestor_li(origin);
    let mut staged = 0usize;
    for owner in owner_li {
      let rule_li = self
        .rule_cache
        .borrow()
        .get(&owner.get())
        .cloned()
        .unwrap_or_default();
      for rule in rule_li {
        if !rule.enabled || !rule_applies(&rule, origin, owner, req.input, is_sys) {
          continue;
        }
        let Some(next_ctx) = ctx.next(rule_depth(&rule)) else {
          stage_loop_error(sink, origin, &rule, ctx);
          continue;
        };
        let event_id = event_id_of(&rule, req.input, req.commit_ts, next_ctx);
        let envelope = envelope_for_rule(
          origin,
          owner,
          req.input.engine_id,
          req.input,
          next_ctx,
          req.commit_ts,
        );
        let target_module = rule.target_fn_path.trim_matches('/').to_owned();
        let entry = OutboxEntry {
          event_id,
          origin_tenant_id: origin.get(),
          runner_tenant_id: owner.get(),
          engine_id: envelope.engine_id.get(),
          source_path: envelope.source_path,
          event_kind: envelope.event_kind,
          commit_ts: envelope.commit_ts,
          trace_id: envelope.trace_id,
          hop_depth: envelope.hop_depth,
          truncated: envelope.truncated,
          locator: envelope.locator.unwrap_or_default(),
          inline_payload: envelope.inline_payload,
          next_attempt_ms: req.commit_ts,
          rule_id: rule.rule_id,
          target_module,
          target_sub_path: String::from("/"),
          target_version: None,
          attempt: 1,
          max_retry: rule.max_retry,
          base_backoff_ms: rule.base_backoff_ms,
          is_alert_rule: rule.is_alert_rule,
        };
        let (key, val) = encode_outbox_row(origin, &entry);
        sink.put(key, val);
        staged += 1;
      }
    }
    Ok(staged)
  }
}

const OUTBOX_VALUE_VER_V1: u8 = 1;

/// Encodes one tenant-shard outbox row using the R03 key and v1 payload layout.
pub fn encode_outbox_row(origin: TenantId, entry: &OutboxEntry) -> (Vec<u8>, Vec<u8>) {
  let payload = icode::encode(entry);
  let key = outbox_key(origin, entry.next_attempt_ms, entry.event_id);
  (key, wrap_outbox_payload(&payload))
}

fn wrap_outbox_payload(payload: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(1 + payload.len());
  out.push(OUTBOX_VALUE_VER_V1);
  out.extend_from_slice(payload);
  out
}

type StagedRow = (Vec<u8>, Vec<u8>);

#[derive(Default)]
struct BatchSink {
  puts: Vec<StagedRow>,
}

impl EventTxnSink for BatchSink {
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) {
    self.puts.push((key, value));
  }

  fn delete(&mut self, _key: Vec<u8>) {}
}

/// Emits `sys/tenant#create` after a child tenant record becomes visible.
pub(crate) async fn emit_tenant_created(
  plane: &TenantPlane<impl KvStore + Clone>,
  tenant: TenantId,
  parent: TenantId,
  now: u64,
) -> Result<()> {
  let input = EventInput {
    engine_id: EngineId::SYS,
    source_path: String::from("sys/tenant"),
    event_kind: String::from("create"),
    payload: format!(
      "{{\"tenant_id\":{},\"parent_id\":{}}}",
      tenant.get(),
      parent.get()
    )
    .into_bytes(),
  };
  let mut sink = BatchSink::default();
  let staged = plane.stage_in_txn(
    &mut sink,
    &TriggerCtx {
      trace_id: tenant.get(),
      hop_depth: 0,
    },
    &EventStageReq {
      origin_tenant_id: tenant,
      commit_ts: now,
      input: &input,
    },
  )?;
  if staged == 0 || sink.puts.is_empty() {
    return Ok(());
  }
  let item_li: Vec<WriteItem> = sink
    .puts
    .into_iter()
    .map(|(key, val)| WriteItem {
      key,
      op: WriteOp::Put(val),
      cond: WriteCond::None,
    })
    .collect();
  plane.store.write_batch(&item_li, None).await?;
  Ok(())
}

fn rule_applies(
  rule: &TriggerRuleRecord,
  origin: TenantId,
  owner: TenantId,
  input: &EventInput,
  is_sys: bool,
) -> bool {
  if rule.tenant_id != owner.get() {
    return false;
  }
  if input.engine_id.get() != rule.engine_id {
    return false;
  }
  if rule.is_alert_rule && input.source_path.starts_with("sys/trigger_error") {
    return false;
  }
  if is_sys {
    if rule.scope == RULE_SCOPE_SELF && origin.get() != owner.get() {
      return false;
    }
  } else if rule.scope != RULE_SCOPE_SELF || origin.get() != owner.get() {
    return false;
  }
  pattern_matches(&rule.source_pattern, &input.source_path, &input.event_kind)
}

fn rule_depth(rule: &TriggerRuleRecord) -> u8 {
  if rule.max_depth == 0 {
    DEFAULT_MAX_DEPTH
  } else if rule.max_depth > HARD_MAX_DEPTH {
    HARD_MAX_DEPTH
  } else {
    rule.max_depth
  }
}

fn pattern_matches(pattern: &str, source_path: &str, event_kind: &str) -> bool {
  if let Some((pat_path, pat_kind)) = pattern.split_once('#') {
    if pat_kind != "*" && !pat_kind.eq_ignore_ascii_case(event_kind) {
      return false;
    }
    return match pat_path.strip_suffix('*') {
      Some(prefix) => source_path.starts_with(prefix),
      None => source_path == pat_path,
    };
  }
  if let Some(prefix) = pattern.strip_suffix('*') {
    return source_path.starts_with(prefix);
  }
  pattern == source_path
}

fn event_id_of(
  rule: &TriggerRuleRecord,
  input: &EventInput,
  commit_ts: u64,
  ctx: TriggerCtx,
) -> u64 {
  let mut raw = Vec::with_capacity(input.source_path.len() + 64);
  raw.extend_from_slice(&rule.rule_id.to_be_bytes());
  raw.extend_from_slice(&ctx.trace_id.to_be_bytes());
  raw.push(ctx.hop_depth);
  raw.extend_from_slice(&commit_ts.to_be_bytes());
  raw.extend_from_slice(input.source_path.as_bytes());
  raw.extend_from_slice(input.event_kind.as_bytes());
  ihash::hash64(&raw)
}

fn stage_loop_error<T: EventTxnSink>(
  sink: &mut T,
  origin: TenantId,
  rule: &TriggerRuleRecord,
  ctx: &TriggerCtx,
) {
  let error_id = ihash::hash64(
    &[
      &rule.rule_id.to_be_bytes()[..],
      &ctx.trace_id.to_be_bytes()[..],
      &[ctx.hop_depth],
    ]
    .concat(),
  );
  let record = TriggerErrorRecord {
    error_id,
    tenant_id: origin.get(),
    rule_id: rule.rule_id,
    trace_id: ctx.trace_id,
    hop_depth: ctx.hop_depth,
    error_code: ERR_LOOP_DEPTH_EXCEEDED,
    message: "LOOP_DEPTH_EXCEEDED".to_owned(),
    created_ms: now_ms(),
  };
  let payload = icode::encode(&record);
  let key = tenant_row_key(
    origin,
    sys_table_id::TRIGGER_ERROR,
    &trigger_error_pk(error_id),
  );
  sink.put(key, wrap_payload(&payload));
}

fn wrap_payload(payload: &[u8]) -> Vec<u8> {
  let stored = StoredValue {
    ver: ValueVer::V1,
    payload: payload.to_vec(),
    index_li: Vec::new(),
  };
  encode_stored(&stored)
}
