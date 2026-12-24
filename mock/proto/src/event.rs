//! Mock `EventEmitSpi` double with rule matching and fault injection.

use std::cell::{Cell, RefCell};

use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoErr, ProtoResult};
use anydb_spi_tenant::{
  AncestorPath, DEFAULT_MAX_DEPTH, EventEnvelope, EventScope, HARD_MAX_DEPTH,
  MAX_INLINE_PAYLOAD_BYTE, TriggerCtx, sys_table_id,
};
use anydb_spi_type::{EngineId, TenantId};
use ihash::{HashMap, HashMapExt};

/// Key-value pair staged into [`MockEventTxnSink`].
pub type StagedKv = (Vec<u8>, Vec<u8>);

/// Deterministic in-memory [`EventTxnSink`] capturing staged put and delete mutations.
#[derive(Debug, Default)]
pub struct MockEventTxnSink {
  put_li: Vec<StagedKv>,
  delete_li: Vec<Vec<u8>>,
}

impl MockEventTxnSink {
  /// Creates an empty transaction sink.
  #[must_use]
  pub const fn new() -> Self {
    Self {
      put_li: Vec::new(),
      delete_li: Vec::new(),
    }
  }

  /// Returns all staged row puts in order.
  #[inline]
  #[must_use]
  pub fn put_li(&self) -> &[StagedKv] {
    &self.put_li
  }

  /// Returns all staged row deletes in order.
  #[inline]
  #[must_use]
  pub fn delete_li(&self) -> &[Vec<u8>] {
    &self.delete_li
  }

  /// Clears all staged mutations.
  #[inline]
  pub fn clear(&mut self) {
    self.put_li.clear();
    self.delete_li.clear();
  }
}

impl EventTxnSink for MockEventTxnSink {
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> ProtoResult<()> {
    self.put_li.push((key, value));
    Ok(())
  }

  fn delete(&mut self, key: Vec<u8>) -> ProtoResult<()> {
    self.delete_li.push(key);
    Ok(())
  }
}

/// Rule entry registered in [`MockEventEmit`] for transactional trigger matching.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MockTriggerRule {
  /// Tenant context under which the rule subscriber executes.
  pub runner_tenant_id: TenantId,
  /// Visibility scope (`SelfOnly` or control-plane `Subtree`).
  pub scope: EventScope,
  /// Maximum trigger hop depth allowed for this rule (`0` selects [`DEFAULT_MAX_DEPTH`]).
  pub max_depth: u8,
  /// Optional source path prefix filter (`""` matches all paths).
  pub source_prefix: &'static str,
}

impl MockTriggerRule {
  /// Creates a `SelfOnly` rule matching any source path under `runner_tenant_id`.
  #[inline]
  #[must_use]
  pub const fn new(runner_tenant_id: TenantId, max_depth: u8) -> Self {
    Self {
      runner_tenant_id,
      scope: EventScope::SelfOnly,
      max_depth,
      source_prefix: "",
    }
  }

  /// Sets the rule visibility scope (`SelfOnly` or `Subtree`).
  #[inline]
  #[must_use]
  pub const fn with_scope(mut self, scope: EventScope) -> Self {
    self.scope = scope;
    self
  }

  /// Restricts this rule to events whose `source_path` starts with `source_prefix`.
  #[inline]
  #[must_use]
  pub const fn with_source_prefix(mut self, source_prefix: &'static str) -> Self {
    self.source_prefix = source_prefix;
    self
  }
}

/// Recorded hop-limit trigger error staged transactionally into `trigger_error`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MockTriggerErrorRecord {
  /// Monotonic error identifier.
  pub error_id: u64,
  /// Origin tenant identifier.
  pub tenant_id: TenantId,
  /// Runner tenant identifier of the rule that hit hop exhaustion.
  pub runner_tenant_id: TenantId,
  /// Causal trace identifier.
  pub event_id: u64,
  /// Incoming hop depth observed when the limit tripped.
  pub hop_depth: u8,
  /// Effective depth ceiling configured on the rule.
  pub max_depth: u8,
  /// Millisecond timestamp of the event.
  pub occurred_ms: u64,
}

type RuleKey = (TenantId, EngineId, bool);

enum StagedMutation {
  Outbox {
    key: Vec<u8>,
    value: Vec<u8>,
    envelope: EventEnvelope,
  },
  Error {
    key: Vec<u8>,
    value: Vec<u8>,
    record: MockTriggerErrorRecord,
  },
}

/// Deterministic in-memory [`EventEmitSpi`] supporting ancestor path matching, truncation, and hop-depth limits.
#[derive(Debug, Default)]
pub struct MockEventEmit {
  rule_map: HashMap<RuleKey, Vec<MockTriggerRule>>,
  ancestor_map: HashMap<TenantId, AncestorPath>,
  envelope_li: RefCell<Vec<EventEnvelope>>,
  error_li: RefCell<Vec<MockTriggerErrorRecord>>,
  fail_next_cnt: Cell<u32>,
  next_seq: Cell<u64>,
}

impl MockEventEmit {
  /// Creates a rule-matching transactional event emitter with no registered rules.
  #[must_use]
  pub fn new() -> Self {
    Self {
      rule_map: HashMap::new(),
      ancestor_map: HashMap::new(),
      envelope_li: RefCell::new(Vec::new()),
      error_li: RefCell::new(Vec::new()),
      fail_next_cnt: Cell::new(0),
      next_seq: Cell::new(1),
    }
  }

  /// Registers the immutable [`AncestorPath`] for `tenant_id` (enabling `Subtree` matching).
  pub fn set_ancestor_path(&mut self, tenant_id: TenantId, path: AncestorPath) {
    self.ancestor_map.insert(tenant_id, path);
  }

  /// Registers a rule for `(tenant_id, engine_id, is_sys)`.
  pub fn add_rule(
    &mut self,
    tenant_id: TenantId,
    engine_id: EngineId,
    is_sys: bool,
    rule: MockTriggerRule,
  ) {
    self
      .rule_map
      .entry((tenant_id, engine_id, is_sys))
      .or_default()
      .push(rule);
  }

  /// Injects `cnt` transient failures into subsequent `stage_in_txn` calls.
  pub fn set_fail_next_cnt(&self, cnt: u32) {
    self.fail_next_cnt.set(cnt);
  }

  /// Returns a cloned snapshot of all staged [`EventEnvelope`] items.
  #[must_use]
  pub fn envelope_li(&self) -> Vec<EventEnvelope> {
    self.envelope_li.borrow().clone()
  }

  /// Returns a cloned snapshot of all staged [`MockTriggerErrorRecord`] items.
  #[must_use]
  pub fn error_li(&self) -> Vec<MockTriggerErrorRecord> {
    self.error_li.borrow().clone()
  }

  /// Clears all recorded envelopes and error records.
  pub fn clear(&self) {
    self.envelope_li.borrow_mut().clear();
    self.error_li.borrow_mut().clear();
  }
}

#[inline]
const fn effective_max_depth(raw: u8) -> u8 {
  if raw == 0 {
    DEFAULT_MAX_DEPTH
  } else if raw > HARD_MAX_DEPTH {
    HARD_MAX_DEPTH
  } else {
    raw
  }
}

fn pattern_matches(pattern: &str, source_path: &str, event_kind: &str) -> bool {
  if pattern.is_empty() {
    return true;
  }
  if !pattern.contains('#') && !pattern.contains('*') {
    return source_path.starts_with(pattern);
  }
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

fn encode_error_key(tenant_id: TenantId, error_id: u64) -> Vec<u8> {
  let mut key = Vec::with_capacity(27);
  key.push(b's');
  key.push(8);
  key.extend_from_slice(&tenant_id.get().to_be_bytes());
  key.extend_from_slice(&sys_table_id::TRIGGER_ERROR.get().to_be_bytes());
  key.push(b'r');
  key.extend_from_slice(&error_id.to_be_bytes());
  key
}

fn encode_error_value(rec: &MockTriggerErrorRecord) -> Vec<u8> {
  let mut val = Vec::with_capacity(42);
  val.extend_from_slice(&rec.error_id.to_be_bytes());
  val.extend_from_slice(&rec.tenant_id.get().to_be_bytes());
  val.extend_from_slice(&rec.runner_tenant_id.get().to_be_bytes());
  val.extend_from_slice(&rec.event_id.to_be_bytes());
  val.push(rec.hop_depth);
  val.push(rec.max_depth);
  val.extend_from_slice(&rec.occurred_ms.to_be_bytes());
  val
}

fn encode_outbox_key(tenant_id: TenantId, commit_ts: u64, seq: u64) -> Vec<u8> {
  let mut key = Vec::with_capacity(25);
  key.push(b'o');
  key.extend_from_slice(&tenant_id.get().to_be_bytes());
  key.extend_from_slice(&commit_ts.to_be_bytes());
  key.extend_from_slice(&seq.to_be_bytes());
  key
}

fn encode_outbox_value(env: &EventEnvelope) -> Vec<u8> {
  let mut val = Vec::with_capacity(32 + env.inline_payload.len());
  val.extend_from_slice(&env.runner_tenant_id.get().to_be_bytes());
  val.extend_from_slice(&env.trace_id.to_be_bytes());
  val.push(env.hop_depth);
  val.push(u8::from(env.truncated));
  val.extend_from_slice(&(env.inline_payload.len() as u32).to_be_bytes());
  val.extend_from_slice(&env.inline_payload);
  val
}

impl EventEmitSpi for MockEventEmit {
  fn has_rules(&self, tenant_id: TenantId, engine_id: EngineId, is_sys: bool) -> bool {
    if let Some(path) = self.ancestor_map.get(&tenant_id) {
      return path.as_slice().iter().any(|&owner| {
        self
          .rule_map
          .get(&(owner, engine_id, is_sys))
          .is_some_and(|rule_li| {
            rule_li
              .iter()
              .any(|rule| path.allows_event_scope(rule.scope, owner, is_sys))
          })
      });
    }
    self
      .rule_map
      .get(&(tenant_id, engine_id, is_sys))
      .is_some_and(|rule_li| {
        rule_li
          .iter()
          .any(|rule| rule.scope == EventScope::SelfOnly || (is_sys && rule.scope == EventScope::Subtree))
      })
  }

  fn stage_in_txn<S: EventTxnSink>(
    &self,
    sink: &mut S,
    ctx: &TriggerCtx,
    req: &EventStageReq<'_>,
  ) -> ProtoResult<usize> {
    let fail_cnt = self.fail_next_cnt.get();
    if fail_cnt > 0 {
      self.fail_next_cnt.set(fail_cnt - 1);
      return Err(ProtoErr::EmitFailed("injected stage failure".into()));
    }
    let is_sys = req.input.engine_id.get() == EngineId::SYS.get();
    let path_opt = self.ancestor_map.get(&req.origin_tenant_id).copied();
    let owner_li: Vec<TenantId> = match path_opt {
      Some(path) => path.as_slice().iter().copied().rev().collect(),
      None => vec![req.origin_tenant_id],
    };

    let mut staged_li: Vec<StagedMutation> = Vec::new();
    let mut staged_cnt = 0usize;
    for owner in owner_li {
      let Some(rule_li) = self
        .rule_map
        .get(&(owner, req.input.engine_id, is_sys))
      else {
        continue;
      };
      for rule in rule_li {
        let scope_ok = match path_opt {
          Some(path) => path.allows_event_scope(rule.scope, owner, is_sys),
          None => match rule.scope {
            EventScope::SelfOnly => owner == req.origin_tenant_id,
            EventScope::Subtree => is_sys && owner == req.origin_tenant_id,
          },
        };
        if !scope_ok {
          continue;
        }
        if !pattern_matches(
          rule.source_prefix,
          &req.input.source_path,
          &req.input.event_kind,
        ) {
          continue;
        }
        let max_depth = effective_max_depth(rule.max_depth);
        let Some(next_ctx) = ctx.next(max_depth) else {
          let error_id = self.next_seq.get();
          self.next_seq.set(error_id.saturating_add(1));
          let record = MockTriggerErrorRecord {
            error_id,
            tenant_id: req.origin_tenant_id,
            runner_tenant_id: rule.runner_tenant_id,
            event_id: ctx.trace_id,
            hop_depth: ctx.hop_depth,
            max_depth,
            occurred_ms: req.occurred_ms,
          };
          let key = encode_error_key(req.origin_tenant_id, error_id);
          let value = encode_error_value(&record);
          staged_li.push(StagedMutation::Error { key, value, record });
          continue;
        };
        let truncated = req.input.payload.len() > MAX_INLINE_PAYLOAD_BYTE;
        let inline_len = req.input.payload.len().min(MAX_INLINE_PAYLOAD_BYTE);
        let seq = self.next_seq.get();
        self.next_seq.set(seq.saturating_add(1));

        let locator = if truncated {
          let mut loc = Vec::with_capacity(24);
          loc.extend_from_slice(&req.origin_tenant_id.get().to_be_bytes());
          loc.extend_from_slice(&req.occurred_ms.to_be_bytes());
          loc.extend_from_slice(&seq.to_be_bytes());
          Some(loc)
        } else {
          None
        };

        let envelope = EventEnvelope {
          origin_tenant_id: req.origin_tenant_id,
          runner_tenant_id: rule.runner_tenant_id,
          engine_id: req.input.engine_id,
          source_path: req.input.source_path.clone(),
          event_kind: req.input.event_kind.clone(),
          commit_ts: req.occurred_ms,
          trace_id: next_ctx.trace_id,
          hop_depth: next_ctx.hop_depth,
          truncated,
          locator,
          inline_payload: req.input.payload[..inline_len].to_vec(),
        };
        let key = encode_outbox_key(req.origin_tenant_id, req.occurred_ms, seq);
        let value = encode_outbox_value(&envelope);
        staged_cnt += 1;
        staged_li.push(StagedMutation::Outbox {
          key,
          value,
          envelope,
        });
      }
    }

    for item in &staged_li {
      match item {
        StagedMutation::Outbox { key, value, .. } | StagedMutation::Error { key, value, .. } => {
          sink.put(key.clone(), value.clone())?;
        }
      }
    }
    let mut env_log = self.envelope_li.borrow_mut();
    let mut err_log = self.error_li.borrow_mut();
    for item in staged_li {
      match item {
        StagedMutation::Outbox { envelope, .. } => env_log.push(envelope),
        StagedMutation::Error { record, .. } => err_log.push(record),
      }
    }
    Ok(staged_cnt)
  }
}
