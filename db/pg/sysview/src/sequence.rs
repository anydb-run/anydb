//! Per-core sequence value state shared by `nextval` and implicit identity
//! allocation.
//!
//! A serial column owns one sequence (`<table>_<column>_seq`). Both the
//! explicit `nextval` call River uses for extended-protocol inserts and the
//! implicit auto-increment path of `INSERT`/`COPY` allocate from this state so
//! generated identifiers never collide.
//!
//! The synchronous expression evaluator cannot perform the KV round trip a
//! distributed reservation needs. `nextval` therefore reports
//! [`Error::SequenceRefill`] when no value is queued, and the enclosing async
//! operator reserves one through the engine before retrying the expression.

use core::fmt;

use anydb_base::{DatabaseId, SchemaId, TenantId};
use ihash::{HashMap, HashSet};

use crate::{Error, Result};

/// One `(tenant, database, schema, sequence)` counter key.
type SequenceKey = (TenantId, DatabaseId, SchemaId, String);

/// One queued distributed reservation request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SequenceRequest {
  /// Tenant owning the sequence.
  pub tenant_id: TenantId,
  /// Database owning the sequence.
  pub db_id: DatabaseId,
  /// Schema containing the sequence.
  pub schema_id: SchemaId,
  /// Sequence name.
  pub name: String,
}

/// One local counter and the distributed values reserved for its next calls.
#[derive(Debug, Clone, Default)]
struct SequenceValue {
  /// Last value handed to the caller.
  value: i64,
  /// Pre-allocated distributed values waiting to be consumed in call order.
  pending: Vec<i64>,
}

/// Values already handed out by one retried expression evaluation.
#[derive(Debug, Default)]
struct ReplayBuffer {
  /// Values emitted by the previous attempt, in call order.
  value_li: Vec<i64>,
  /// Number of replayed values consumed by the current attempt.
  cursor: usize,
}

/// Sequence counters owned by one engine core.
#[derive(Default)]
pub struct SequenceState {
  value_map: HashMap<SequenceKey, SequenceValue>,
  request_set: HashSet<SequenceKey>,
  replay_map: HashMap<SequenceKey, ReplayBuffer>,
  /// Nesting depth of the async evaluations currently running.
  eval_depth: u32,
}

impl fmt::Debug for SequenceState {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("SequenceState")
      .field("sequence_cnt", &self.value_map.len())
      .field("request_cnt", &self.request_set.len())
      .field("replay_cnt", &self.replay_map.len())
      .finish()
  }
}

impl SequenceState {
  /// Builds an empty state with no allocated values.
  pub fn new() -> Self {
    Self::default()
  }

  /// Consumes one pre-allocated distributed value.
  ///
  /// When no value is queued, the request is recorded and
  /// [`Error::SequenceRefill`] is returned so the async caller can reserve one
  /// through the distributed allocator before retrying.
  pub fn nextval(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Result<i64> {
    let key = (tenant_id, db_id, schema_id, name.to_owned());
    // A retried expression must observe the values it already consumed, so
    // the first `nextval` of the new attempt replays instead of stealing the
    // value reserved for a later call.
    if let Some(replay) = self.replay_map.get_mut(&key)
      && replay.cursor < replay.value_li.len()
    {
      let value = replay.value_li[replay.cursor];
      replay.cursor += 1;
      if let Some(entry) = self.value_map.get_mut(&key) {
        entry.value = value;
      }
      return Ok(value);
    }
    let consumed = self
      .value_map
      .get_mut(&key)
      .filter(|entry| !entry.pending.is_empty())
      .map(|entry| {
        let value = entry.pending.remove(0);
        entry.value = value;
        value
      });
    if let Some(value) = consumed {
      if self.eval_depth > 0 {
        let replay = self.replay_map.entry(key).or_default();
        replay.value_li.push(value);
        replay.cursor = replay.value_li.len();
      }
      return Ok(value);
    }
    self.request_set.insert(key);
    Err(Error::SequenceRefill)
  }

  /// Marks the start of one async expression evaluation.
  ///
  /// Replay buffers left over from an interrupted caller are discarded so a
  /// stale expression can never replay values into an unrelated statement.
  pub fn begin_eval(&mut self) {
    if self.eval_depth == 0 {
      self.replay_map.clear();
    }
    self.eval_depth = self.eval_depth.saturating_add(1);
  }

  /// Rewinds the replay cursors before retrying an expression after a refill.
  pub fn reset_eval_cursor(&mut self) {
    for replay in self.replay_map.values_mut() {
      replay.cursor = 0;
    }
  }

  /// Marks the end of one async expression evaluation.
  ///
  /// Once the outermost evaluation finishes, every replay buffer is dropped
  /// because the next evaluation starts from fresh values.
  pub fn finish_eval(&mut self) {
    self.eval_depth = self.eval_depth.saturating_sub(1);
    if self.eval_depth == 0 {
      self.replay_map.clear();
    }
  }

  /// Drains every queued refill request.
  pub fn take_request_li(&mut self) -> Vec<SequenceRequest> {
    let mut out = Vec::with_capacity(self.request_set.len());
    for (tenant_id, db_id, schema_id, name) in self.request_set.drain() {
      out.push(SequenceRequest {
        tenant_id,
        db_id,
        schema_id,
        name,
      });
    }
    out
  }

  /// Queues one distributed value for the next `nextval` call.
  pub fn push_allocated(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
    value: i64,
  ) {
    let key = (tenant_id, db_id, schema_id, name.to_owned());
    self.request_set.remove(&key);
    let entry = self.value_map.entry(key).or_default();
    entry.pending.push(value);
  }

  /// Sets the last allocated value without queueing a distributed value.
  ///
  /// The implicit insert path calls this after the distributed allocator
  /// returns an identifier, keeping explicit `nextval` coherent with it.
  /// Values already queued for `nextval` stay queued: pre-reserving a
  /// multi-call default expression must not discard earlier reservations.
  pub fn setval_local(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
    value: i64,
  ) {
    let key = (tenant_id, db_id, schema_id, name.to_owned());
    self.request_set.remove(&key);
    self.value_map.entry(key).or_default().value = value;
  }

  /// Returns the last value handed to the caller, if any.
  pub fn last_val(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) -> Option<i64> {
    self
      .value_map
      .get(&(tenant_id, db_id, schema_id, name.to_owned()))
      .map(|entry| entry.value)
  }

  /// Drops every local counter and queued request.
  pub fn clear_all(&mut self) {
    self.value_map.clear();
    self.request_set.clear();
    self.replay_map.clear();
    self.eval_depth = 0;
  }

  /// Drops every counter and request owned by one `(tenant, database)` pair.
  pub fn clear_db(&mut self, tenant_id: TenantId, db_id: DatabaseId) {
    let owned = |(tid, db, ..): &SequenceKey| *tid == tenant_id && *db == db_id;
    self.value_map.retain(|key, _| !owned(key));
    self.request_set.retain(|key| !owned(key));
    self.replay_map.retain(|key, _| !owned(key));
  }

  /// Drops one local counter and any queued request.
  pub fn invalidate_seq(
    &mut self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    name: &str,
  ) {
    let key = (tenant_id, db_id, schema_id, name.to_owned());
    self.value_map.remove(&key);
    self.request_set.remove(&key);
    self.replay_map.remove(&key);
  }
}
