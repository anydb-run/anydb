//! Oracle `sequence.NEXTVAL` / `sequence.CURRVAL` projection.
//!
//! A session that attaches a distributed [`AutoIdCache`] reserves every value
//! from the durable `SYS_AUTOID` watermark. Without one, the sequence follows
//! its [`SequenceMeta`] locally, so a standalone test or an embedded session
//! still observes `START`, `INCREMENT`, `MIN`, `MAX` and `CYCLE`. `CURRVAL`
//! reads the last value this session handed out and rejects a sequence that
//! never advanced with the `ORA-08002` diagnostic.

use core::{cell::RefCell, fmt, iter::repeat_n};
use std::rc::Rc;

use anydb_autoid::{AutoIdKey, AutoIdKind, SYS_DOMAIN_FLAG};
use anydb_base::{DatabaseId, OwnedDatum, SqlType, TenantId};
use anydb_kv::{KvClient, TiKvClient};
use anydb_plan::{SequenceCall, SequenceCallKind};
use anydb_sql_dialect::SqlDialect;
use ihash::HashMap;

use crate::{
  chunk::DataChunk,
  context::ExecContext,
  dml::AutoIdCache,
  error::{Error, Result},
  eval::SysViewHostSpi,
  operator::{ExecutorMeta, PhysExec, next_boxed},
};

/// Declared policy of one standalone sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SequenceMeta {
  /// First value returned by `NEXTVAL`.
  pub start: i64,
  /// Step between consecutive values.
  pub increment: i64,
  /// Lowest value the sequence may return.
  pub min_value: i64,
  /// Highest value the sequence may return.
  pub max_value: i64,
  /// Whether the sequence wraps instead of reporting exhaustion.
  pub cycle: bool,
}

impl Default for SequenceMeta {
  fn default() -> Self {
    Self {
      start: 1,
      increment: 1,
      min_value: i64::MIN,
      max_value: i64::MAX,
      cycle: false,
    }
  }
}

/// One sequence cursor.
#[derive(Debug, Clone, Copy)]
struct Cursor {
  /// Value the next `NEXTVAL` returns.
  next: i64,
  /// Last value handed to the caller.
  curr: i64,
  /// Whether the sequence reached its bound without `CYCLE`.
  exhausted: bool,
}

/// Session sequence allocation and last-value state.
pub struct SequenceState<B: KvClient = TiKvClient> {
  curr: HashMap<u64, i64>,
  cursor: HashMap<u64, Cursor>,
  auto_id: Option<Rc<AutoIdCache<B>>>,
}

impl<B: KvClient> Default for SequenceState<B> {
  fn default() -> Self {
    Self {
      curr: HashMap::default(),
      cursor: HashMap::default(),
      auto_id: None,
    }
  }
}

impl<B: KvClient> fmt::Debug for SequenceState<B> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("SequenceState")
      .field("curr", &self.curr)
      .field("cursor_cnt", &self.cursor.len())
      .field("distributed", &self.auto_id.is_some())
      .finish()
  }
}

impl<B: KvClient> SequenceState<B> {
  /// Creates an empty session state.
  pub fn new() -> Self {
    Self::default()
  }

  /// Attaches the distributed allocator shared with the enclosing engine.
  #[must_use]
  pub fn with_auto_id(mut self, auto_id: Rc<AutoIdCache<B>>) -> Self {
    self.auto_id = Some(auto_id);
    self
  }

  /// Distributed allocator of this session, if any.
  #[inline]
  pub fn auto_id(&self) -> Option<&Rc<AutoIdCache<B>>> {
    self.auto_id.as_ref()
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

  /// Advances one standalone sequence under `meta`.
  fn nextval(&mut self, seq_id: u64, name: &str, meta: SequenceMeta) -> Result<i64> {
    if meta.increment == 0 {
      return Err(Error::Invalid("sequence increment must not be zero"));
    }
    let cursor = self.cursor.entry(seq_id).or_insert(Cursor {
      next: meta.start,
      curr: meta.start,
      exhausted: false,
    });
    if cursor.exhausted {
      return Err(Error::SequenceExhausted(String::from(name)));
    }
    let value = cursor.next;
    if value < meta.min_value || value > meta.max_value {
      cursor.exhausted = true;
      return Err(Error::SequenceExhausted(String::from(name)));
    }
    cursor.curr = value;
    let (next, exhausted) = advance(value, meta.increment, meta);
    cursor.next = next;
    cursor.exhausted = exhausted;
    self.curr.insert(seq_id, value);
    Ok(value)
  }
}

/// Computes the value after `value`, wrapping or marking the sequence exhausted.
fn advance(value: i64, increment: i64, meta: SequenceMeta) -> (i64, bool) {
  match value.checked_add(increment) {
    Some(next) if next >= meta.min_value && next <= meta.max_value => (next, false),
    _ if meta.cycle => (
      if increment >= 0 {
        meta.min_value
      } else {
        meta.max_value
      },
      false,
    ),
    _ => (value, true),
  }
}

/// Maps one durable distributed tick to the configured sequence value.
///
/// The allocator hands out a monotone `tick >= 1` shared by every compute
/// node and persisted across restarts. The mapping is therefore deterministic:
/// the first `prefix` values follow `start + k * increment`, then a `CYCLE`
/// sequence restarts at `min_value` for a positive step (or `max_value` for a
/// negative one), matching the local cursor exactly.
fn map_distributed_tick(tick: i64, name: &str, meta: SequenceMeta) -> Result<i64> {
  if meta.increment == 0 {
    return Err(Error::Invalid("sequence increment must not be zero"));
  }
  if meta.start < meta.min_value || meta.start > meta.max_value {
    return Err(Error::Invalid("sequence start is outside its bounds"));
  }
  let step = i128::from(meta.increment);
  let start = i128::from(meta.start);
  let min = i128::from(meta.min_value);
  let max = i128::from(meta.max_value);
  let k = i128::from(tick.max(1)) - 1;
  let prefix = if step > 0 {
    (max - start) / step + 1
  } else {
    (start - min) / (-step) + 1
  };
  let value = if k < prefix {
    start + k * step
  } else {
    if !meta.cycle {
      return Err(Error::SequenceExhausted(String::from(name)));
    }
    let span = (max - min) / step.abs() + 1;
    let offset = (k - prefix) % span;
    if step > 0 {
      min + offset * step
    } else {
      max + offset * step
    }
  };
  i64::try_from(value).map_err(|_| Error::SequenceExhausted(String::from(name)))
}

/// Sequence projection operator.
pub struct SequenceExec<B: KvClient = TiKvClient> {
  input: Box<PhysExec<B>>,
  out_ty: Vec<SqlType>,
  call_li: Vec<SequenceCall>,
  state: Rc<RefCell<SequenceState<B>>>,
  meta: SequenceMeta,
  /// Per-occurrence metadata; index-aligned with `call_li`.
  meta_li: Vec<SequenceMeta>,
  done: bool,
}

impl<B: KvClient> SequenceExec<B> {
  /// Creates the projection.
  pub fn new(
    input: Box<PhysExec<B>>,
    out_ty: Vec<SqlType>,
    call_li: Vec<SequenceCall>,
  ) -> Result<Self> {
    Ok(Self {
      input,
      out_ty,
      call_li,
      state: Rc::new(RefCell::new(SequenceState::new())),
      meta: SequenceMeta::default(),
      meta_li: Vec::new(),
      done: false,
    })
  }

  /// Shares one session sequence state across statements.
  pub fn with_state(mut self, state: Rc<RefCell<SequenceState<B>>>) -> Self {
    self.state = state;
    self
  }

  /// Uses explicit sequence bounds and step.
  #[must_use]
  pub const fn with_meta(mut self, meta: SequenceMeta) -> Self {
    self.meta = meta;
    self
  }

  /// Uses independent metadata per sequence occurrence.
  #[must_use]
  pub fn with_meta_li(mut self, meta_li: Vec<SequenceMeta>) -> Self {
    self.meta_li = meta_li;
    self
  }

  /// Session state of this projection.
  pub fn state(&self) -> &Rc<RefCell<SequenceState<B>>> {
    &self.state
  }

  /// Restarts the input scan.
  pub fn reset(&mut self) -> Result<()> {
    self.input.reset()?;
    self.done = false;
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if self.done {
      return Ok(None);
    }
    let now_ms = u64::try_from(ctx.now_micro.max(0) / 1_000).unwrap_or(0);
    let state = ctx
      .sequence_state
      .as_ref()
      .map_or_else(|| Rc::clone(&self.state), Rc::clone);
    while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
      ctx.checkpoint().await?;
      let mut out = Vec::with_capacity(chunk.row_len());
      for mut row in chunk.into_row_li() {
        for (call_index, call) in self.call_li.iter().enumerate() {
          let meta = self.meta_li.get(call_index).copied().unwrap_or(self.meta);
          let value = match call.kind {
            SequenceCallKind::NextVal => {
              let key = sequence_key(ctx.tenant_id, ctx.db_id, &call.name);
              let distributed = state
                .borrow()
                .auto_id()
                .cloned()
                .or_else(|| ctx.auto_id.clone());
              match distributed {
                Some(cache) => {
                  let tick = ctx
                    .race(cache.alloc_one(key, AutoIdKind::Int8, now_ms))
                    .await??;
                  let value = map_distributed_tick(tick, &call.name, meta)?;
                  state.borrow_mut().store(key.seq_id(), value);
                  value
                }
                None => state.borrow_mut().nextval(key.seq_id(), &call.name, meta)?,
              }
            }
            SequenceCallKind::CurrVal => {
              let key = sequence_key(ctx.tenant_id, ctx.db_id, &call.name);
              state.borrow().currval(key.seq_id(), &call.name)?
            }
          };
          row.push(OwnedDatum::Int8(value));
        }
        out.push(row);
      }
      if !out.is_empty() {
        return Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), out)?));
      }
    }
    self.done = true;
    Ok(None)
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

  /// Width of one output row.
  pub fn row_width(base_width: usize, call_cnt: usize) -> usize {
    base_width.saturating_add(call_cnt)
  }
}

/// Stable auto-increment key of one folded sequence name.
fn sequence_key(tenant_id: TenantId, db_id: DatabaseId, name: &str) -> AutoIdKey {
  let seq_id = ihash::hash64(name.as_bytes()) & !SYS_DOMAIN_FLAG;
  AutoIdKey::from_raw(tenant_id.get(), db_id.get(), seq_id)
}

impl<B: KvClient> ExecutorMeta for SequenceExec<B> {
  fn name(&self) -> &'static str {
    "Sequence"
  }

  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}
