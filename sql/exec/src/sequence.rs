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

use anydb_autoid::{AutoIdKey, AutoIdKind};
use anydb_base::OwnedDatum;
use anydb_plan::{SequenceCall, SequenceCallKind};
use anydb_spi_kv::KvStore;
use anydb_spi_type::SqlType;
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

/// Deterministic sequence slot key eliminating 64-bit name hash collisions.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum SeqSlotKey {
  /// Catalog-bound sequence addressed bijectively by `(schema_id, seq_id)`.
  Bound { schema_id: u64, seq_id: u64 },
  /// Unbound session-local sequence addressed by its exact folded name.
  Unbound(Box<str>),
}

impl SeqSlotKey {
  fn from_parts(bound: Option<(u64, u64)>, name: &str) -> Self {
    match bound {
      Some((schema_id, seq_id)) => Self::Bound { schema_id, seq_id },
      None => Self::Unbound(Box::from(name)),
    }
  }
}

/// Session sequence allocation and last-value state.
pub struct SequenceState<B: KvStore> {
  curr: HashMap<SeqSlotKey, i64>,
  cursor: HashMap<SeqSlotKey, Cursor>,
  auto_id: Option<Rc<AutoIdCache<B>>>,
}

impl<B: KvStore> Default for SequenceState<B> {
  fn default() -> Self {
    Self {
      curr: HashMap::default(),
      cursor: HashMap::default(),
      auto_id: None,
    }
  }
}

impl<B: KvStore> fmt::Debug for SequenceState<B> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("SequenceState")
      .field("curr", &self.curr)
      .field("cursor_cnt", &self.cursor.len())
      .field("distributed", &self.auto_id.is_some())
      .finish()
  }
}

impl<B: KvStore> SequenceState<B> {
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
  fn currval_slot(&self, slot: &SeqSlotKey, name: &str) -> Result<i64> {
    self
      .curr
      .get(slot)
      .copied()
      .ok_or_else(|| Error::CurrvalBeforeNextval(name.into()))
  }

  /// Records one freshly allocated value.
  fn store_slot(&mut self, slot: SeqSlotKey, value: i64) {
    self.curr.insert(slot, value);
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
  fn nextval(&mut self, slot: SeqSlotKey, name: &str, meta: SequenceMeta) -> Result<i64> {
    if meta.increment == 0 {
      return Err(Error::Invalid("sequence increment must not be zero"));
    }
    let cursor = self.cursor.entry(slot.clone()).or_insert(Cursor {
      next: meta.start,
      curr: meta.start,
      exhausted: false,
    });
    if cursor.exhausted {
      return Err(Error::SequenceExhausted(name.into()));
    }
    let value = cursor.next;
    if value < meta.min_value || value > meta.max_value {
      cursor.exhausted = true;
      return Err(Error::SequenceExhausted(name.into()));
    }
    cursor.curr = value;
    let (next, exhausted) = advance(value, meta.increment, meta);
    cursor.next = next;
    cursor.exhausted = exhausted;
    self.curr.insert(slot, value);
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
      return Err(Error::SequenceExhausted(name.into()));
    }
    let span = (max - min) / step.abs() + 1;
    let offset = (k - prefix) % span;
    if step > 0 {
      min + offset * step
    } else {
      max + offset * step
    }
  };
  i64::try_from(value).map_err(|_| Error::SequenceExhausted(name.into()))
}

/// Sequence projection operator.
pub struct SequenceExec<B: KvStore> {
  input: Box<PhysExec<B>>,
  out_ty: Vec<SqlType>,
  call_li: Vec<SequenceCall>,
  state: Rc<RefCell<SequenceState<B>>>,
  meta: SequenceMeta,
  /// Per-occurrence metadata; index-aligned with `call_li`.
  meta_li: Vec<SequenceMeta>,
  /// Default catalog `(schema_id, seq_id)` when `seq_id_li` omits an entry.
  seq_id: Option<(u64, u64)>,
  /// Per-occurrence catalog `(schema_id, seq_id)`; index-aligned with `call_li`.
  seq_id_li: Vec<Option<(u64, u64)>>,
  /// Prefetched distributed ticks per `NEXTVAL` occurrence; index-aligned
  /// with `call_li`.
  tick_cache_li: Vec<TickCache>,
  done: bool,
}

/// Row-level single-value cache of one prefetched distributed sequence batch.
struct TickCache {
  /// Remaining ticks in allocation order.
  tick_li: Vec<i64>,
  /// Next slot the following row consumes.
  cursor: usize,
}

impl TickCache {
  fn empty() -> Self {
    Self {
      tick_li: Vec::new(),
      cursor: 0,
    }
  }

  /// Pops the next tick, returning `None` once the batch is drained.
  fn take(&mut self) -> Option<i64> {
    let tick = self.tick_li.get(self.cursor).copied();
    if tick.is_some() {
      self.cursor = self.cursor.saturating_add(1);
      // Freed batches keep only the drained tail slots alive.
      if self.cursor == self.tick_li.len() {
        self.tick_li.clear();
        self.cursor = 0;
      }
    }
    tick
  }
}

impl<B: KvStore> SequenceExec<B> {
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
      seq_id: None,
      seq_id_li: Vec::new(),
      tick_cache_li: Vec::new(),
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

  /// Binds a default `(schema_id, seq_id)` catalog identity for every occurrence.
  #[must_use]
  pub const fn with_seq_id(mut self, schema_id: u64, seq_id: u64) -> Self {
    self.seq_id = Some((schema_id, seq_id));
    self
  }

  /// Binds independent `(schema_id, seq_id)` catalog identities per occurrence.
  #[must_use]
  pub fn with_seq_id_li(mut self, seq_id_li: Vec<Option<(u64, u64)>>) -> Self {
    self.seq_id_li = seq_id_li;
    self
  }

  /// Resolves the deterministic catalog `(schema_id, seq_id)` for `call_index`.
  #[inline]
  fn bound_seq_id(&self, call_index: usize) -> Option<(u64, u64)> {
    self
      .seq_id_li
      .get(call_index)
      .copied()
      .flatten()
      .or(self.seq_id)
  }

  /// Restarts the input scan and drops every prefetched batch.
  pub fn reset(&mut self) -> Result<()> {
    self.input.reset()?;
    self.tick_cache_li.clear();
    self.done = false;
    Ok(())
  }

  /// Reserves one distributed batch covering the whole chunk demand.
  ///
  /// Every row of one pulled chunk consumes exactly one tick per `NEXTVAL`
  /// occurrence, so one `alloc_batch_budget` round trip replaces the per-row
  /// allocation; the popped values become the row-level single-value cache.
  async fn refill_tick_cache<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    call_index: usize,
    demand: usize,
    cache: &AutoIdCache<B>,
    now_ms: u64,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let call = self
      .call_li
      .get(call_index)
      .ok_or(Error::Invalid("sequence occurrence is out of range"))?;
    let Some((schema_id, seq_id)) = self.bound_seq_id(call_index) else {
      return Err(Error::Invalid(
        "unbound sequence requires catalog seq_id for distributed allocation",
      ));
    };
    let key = AutoIdKey::domain(
      AutoIdKind::NamedSeq,
      ctx.org_id.get(),
      ctx.db_id.get(),
      seq_id,
      schema_id,
    );
    while self.tick_cache_li.len() <= call_index {
      self.tick_cache_li.push(TickCache::empty());
    }
    let Some(slot) = self.tick_cache_li.get_mut(call_index) else {
      return Err(Error::Invalid("sequence occurrence is out of range"));
    };
    slot.tick_li.clear();
    slot.cursor = 0;
    if demand == 0 {
      return Ok(());
    }
    let count =
      u64::try_from(demand).map_err(|_| Error::SequenceExhausted(call.name.as_str().into()))?;
    let budget = ctx.budget;
    let range = ctx
      .race(cache.alloc_batch_budget(key, AutoIdKind::NamedSeq, count, now_ms, budget))
      .await??;
    slot.tick_li.reserve(demand);
    for tick in range {
      slot.tick_li.push(tick);
    }
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if self.done {
      return Ok(None);
    }
    let now_ms = (ctx.now_micro.max(0) / 1_000) as u64;
    let state = ctx
      .sequence_state
      .as_ref()
      .map_or_else(|| Rc::clone(&self.state), Rc::clone);
    while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
      ctx.checkpoint().await?;
      let distributed = state
        .borrow()
        .auto_id()
        .cloned()
        .or_else(|| ctx.auto_id.clone());
      // One batch reservation per `NEXTVAL` occurrence replaces the per-row
      // allocation round trip.
      if distributed.is_some() {
        for call_index in 0..self.call_li.len() {
          let is_nextval = self
            .call_li
            .get(call_index)
            .is_some_and(|call| call.kind == SequenceCallKind::NextVal);
          if is_nextval {
            let cache = distributed
              .as_ref()
              .ok_or(Error::Invalid("sequence allocator is missing"))?;
            self
              .refill_tick_cache(call_index, chunk.row_len(), cache, now_ms, ctx)
              .await?;
          }
        }
      }
      let mut out = Vec::with_capacity(chunk.row_len());
      for mut row in chunk.row_iter() {
        for (call_index, call) in self.call_li.iter().enumerate() {
          let meta = self.meta_li.get(call_index).copied().unwrap_or(self.meta);
          let slot = SeqSlotKey::from_parts(self.bound_seq_id(call_index), &call.name);
          let value = match call.kind {
            SequenceCallKind::NextVal => match &distributed {
              Some(_) => {
                let tick = self
                  .tick_cache_li
                  .get_mut(call_index)
                  .and_then(TickCache::take)
                  .ok_or(Error::Invalid("sequence tick batch is drained"))?;
                let value = map_distributed_tick(tick, &call.name, meta)?;
                state.borrow_mut().store_slot(slot, value);
                value
              }
              None => state.borrow_mut().nextval(slot, &call.name, meta)?,
            },
            SequenceCallKind::CurrVal => state.borrow().currval_slot(&slot, &call.name)?,
          };
          row.push(OwnedDatum::Int8(value));
        }
        out.push(row);
      }
      if !out.is_empty() {
        return Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), out)?));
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
}

impl<B: KvStore> ExecutorMeta for SequenceExec<B> {
  fn name(&self) -> &'static str {
    "Sequence"
  }

  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}
