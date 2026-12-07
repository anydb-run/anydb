//! Oracle `sequence.NEXTVAL` / `sequence.CURRVAL` projection.
//!
//! Values come from an `anydb_autoid` window cache; `CURRVAL` reads the last
//! value this session handed out and rejects a sequence that never advanced
//! with the `ORA-08002` diagnostic.

use core::{cell::RefCell, iter::repeat_n};
use std::rc::Rc;

use anydb_autoid::{
  AutoIdCfg, AutoIdKey, AutoIdKind, BoundedAutoIdCache, MemAutoIdStore, SYS_DOMAIN_FLAG,
};
use anydb_base::{DatabaseId, OwnedDatum, SqlType, TenantId};
use anydb_plan::{SequenceCall, SequenceCallKind};
use anydb_sql_dialect::SqlDialect;
use ihash::HashMap;

use crate::{
  chunk::DataChunk,
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  operator::{ExecutorMeta, PhysExec, collect_all_async},
};

/// Last value each sequence handed out in this session.
#[derive(Debug, Default)]
pub struct SequenceState {
  curr: HashMap<u64, i64>,
}

impl SequenceState {
  /// Creates an empty session state.
  pub fn new() -> Self {
    Self::default()
  }

  /// Reads the last value of one sequence.
  pub fn currval(&self, seq_id: u64, name: &str) -> Result<i64> {
    self
      .curr
      .get(&seq_id)
      .copied()
      .ok_or_else(|| Error::CurrvalBeforeNextval(String::from(name)))
  }

  /// Records one freshly allocated value.
  pub fn store(&mut self, seq_id: u64, value: i64) {
    self.curr.insert(seq_id, value);
  }

  /// Number of sequences advanced in this session.
  pub fn len(&self) -> usize {
    self.curr.len()
  }

  /// Whether no sequence has advanced yet.
  pub fn is_empty(&self) -> bool {
    self.curr.is_empty()
  }
}

/// Sequence projection operator.
pub struct SequenceExec {
  input: Box<PhysExec>,
  out_ty: Vec<SqlType>,
  call_li: Vec<SequenceCall>,
  cache: BoundedAutoIdCache<MemAutoIdStore>,
  state: Rc<RefCell<SequenceState>>,
  done: bool,
}

impl SequenceExec {
  /// Creates the projection with a fresh in-memory auto-increment source.
  pub fn new(
    input: Box<PhysExec>,
    out_ty: Vec<SqlType>,
    call_li: Vec<SequenceCall>,
  ) -> Result<Self> {
    let cache = BoundedAutoIdCache::new(MemAutoIdStore::new(), AutoIdCfg::default())?;
    Ok(Self {
      input,
      out_ty,
      call_li,
      cache,
      state: Rc::new(RefCell::new(SequenceState::new())),
      done: false,
    })
  }

  /// Shares one session sequence state across statements.
  pub fn with_state(mut self, state: Rc<RefCell<SequenceState>>) -> Self {
    self.state = state;
    self
  }

  /// Session state of this projection.
  pub fn state(&self) -> &Rc<RefCell<SequenceState>> {
    &self.state
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if self.done {
      return Ok(None);
    }
    self.done = true;
    let row_li = collect_all_async(&mut self.input, ctx).await?;
    let now_ms = u64::try_from(ctx.now_micro.max(0) / 1_000).unwrap_or(0);
    let mut out = Vec::with_capacity(row_li.len());
    for row in row_li {
      ctx.checkpoint().await?;
      let mut extended = row;
      for call in &self.call_li {
        let value = match call.kind {
          SequenceCallKind::NextVal => {
            let key = sequence_key(ctx.tenant_id, ctx.db_id, &call.name);
            let value = self.cache.alloc_one(key, AutoIdKind::Int8, now_ms).await?;
            self.state.borrow_mut().store(key.seq_id(), value);
            value
          }
          SequenceCallKind::CurrVal => {
            let key = sequence_key(ctx.tenant_id, ctx.db_id, &call.name);
            self.state.borrow().currval(key.seq_id(), &call.name)?
          }
        };
        extended.push(OwnedDatum::Int8(value));
      }
      out.push(extended);
    }
    if out.is_empty() {
      return Ok(None);
    }
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), out)?))
  }

  /// Output schema including one `Int8` column per occurrence.
  pub fn schema(&self) -> &[SqlType] {
    &self.out_ty
  }

  /// Appends one `Int8` column per call to `input_ty`.
  pub fn output_ty(input_ty: &[SqlType], call_cnt: usize) -> Vec<SqlType> {
    let mut out = Vec::with_capacity(input_ty.len().saturating_add(call_cnt));
    out.extend_from_slice(input_ty);
    out.extend(repeat_n(SqlType::Int8, call_cnt));
    out
  }

  /// Materializes every input row for callers that need the raw rows.
  pub fn row_width(base_width: usize, call_cnt: usize) -> usize {
    base_width.saturating_add(call_cnt)
  }
}

/// Stable auto-increment key of one folded sequence name.
fn sequence_key(tenant_id: TenantId, db_id: DatabaseId, name: &str) -> AutoIdKey {
  let seq_id = ihash::hash64(name.as_bytes()) & !SYS_DOMAIN_FLAG;
  AutoIdKey::from_raw(tenant_id.get(), db_id.get(), seq_id)
}

impl ExecutorMeta for SequenceExec {
  fn name(&self) -> &'static str {
    "Sequence"
  }

  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}
