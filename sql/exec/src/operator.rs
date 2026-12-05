//! Vectorized pull operators.
//!
//! The async pull loop uses an explicit `match self` so no virtual table or
//! boxed future sits on the hot path. The synchronous metadata trait
//! [`ExecutorMeta`] is the only `#[enum_dispatch]` surface. Portal truncation
//! lives only in [`PhysExec::pull_portal`]; internal parent-child pulls consume
//! whole batches so a nested operator never observes `max_row`.

use core::{
  cell::RefCell,
  cmp::Ordering,
  future::Future,
  iter::repeat_n,
  mem::{size_of, take},
  pin::Pin,
};
use std::{
  collections::{BinaryHeap, VecDeque},
  rc::Rc,
};

use anydb_base::{ColId, OwnedDatum, PgArray, PgNumeric, SqlType};
use anydb_index::Handle;
use anydb_plan::SubqueryKind;
use anydb_sql_dialect::{NullsOrder, SqlDialect};
use anydb_sql_ir::{NullOrder, SortDir};
use anydb_store::{SqlTxn, TableStore};
use enum_dispatch::enum_dispatch;
use hio::sync::Mutex;
use ihash::{HashMap, HashMapExt, HashSet};
use smallvec::SmallVec;

use crate::{
  aggregate::{
    AggSpec, AggregateExec, GroupState, feed_group_row, finalize_group_agg, new_group_state,
  },
  analyze::AnalyzeExec,
  chunk::{DEFAULT_CHUNK_ROW_CNT, DataChunk, DataRow},
  context::ExecContext,
  dml::{DeleteExec, InsertExec, MergeExec, UpdateExec},
  error::{Error, Result},
  eval::{OuterRowCell, SubqueryCell, SysViewHostSpi, eval_row_async},
  expr::{Predicate, ScalarExpr, cmp_datum},
  runtime_filter::{RuntimeFilter, canonical_encode},
  scan::{ScanExec, encode_pk_handle_ordered},
  spill::{MemSpillDevice, RunFilterKind, SpillBackend, SpillManager},
  window::WindowExec,
};

/// Number of Grace hash partitions.
const GRACE_PART_CNT: u16 = 16;
/// Partition holding rows whose join key is SQL `NULL`.
const GRACE_NULL_PART: u16 = GRACE_PART_CNT;
/// Merge fan-in of the external sort.
const MERGE_FAN_IN: usize = 2;
/// Upper bound on top-N heap slots preallocated from a query `LIMIT`.
const TOP_PREALLOC_MAX: usize = 1_024;

/// Synchronous metadata shared by every physical operator.
#[enum_dispatch]
pub trait ExecutorMeta {
  /// Human-readable operator name.
  fn name(&self) -> &'static str;

  /// Declared output types.
  fn out_ty(&self) -> &[SqlType];
}

/// One physical operator.
#[enum_dispatch(ExecutorMeta)]
pub enum PhysExec {
  /// One row with no columns.
  SingleRow(SingleRowExec),
  /// Literal rows.
  Values(ValuesExec),
  /// Data-modifying CTE materialized once per statement.
  Cte(CteExec),
  /// Row filter.
  Filter(FilterExec),
  /// Projection.
  Project(ProjectExec),
  /// Row limit and offset.
  Limit(LimitExec),
  /// Exact duplicate removal.
  Distinct(DistinctExec),
  /// External merge sort.
  Sort(SortedExec),
  /// Hash join with a static runtime filter.
  HashJoin(HashJoinExec),
  /// Batched primary-key lookup join against an unpartitioned base table.
  PkLookupJoin(Box<PkLookupJoinExec>),
  /// Sort-merge join.
  MergeJoin(MergeJoinExec),
  /// Aggregation.
  Aggregate(AggregateExec),
  /// Window evaluation.
  Window(WindowExec),
  /// Set operation.
  SetOp(SetOpExec),
  /// Recursive CTE work-table iteration.
  Recursive(RecursiveExec),
  /// Pre-executed scalar, `EXISTS` and `IN` subqueries.
  Subquery(SubqueryExec),
  /// Per-row correlated scalar, `EXISTS` and `IN` subqueries.
  CorrelatedSubquery(Box<CorrelatedSubqueryExec>),
  /// Correlated `LATERAL` join.
  LateralJoin(LateralJoinExec),
  /// Recursive CTE work-table iteration rebuilt from the plan.
  RecursiveCte(RecursiveCteExec),
  /// One recursive work-table snapshot.
  Delta(DeltaExec),
  /// Scan source.
  Scan(Box<ScanExec>),
  /// `INSERT`.
  Insert(InsertExec),
  /// `UPDATE`.
  Update(UpdateExec),
  /// `DELETE`.
  Delete(DeleteExec),
  /// `MERGE`.
  Merge(Box<MergeExec>),
  /// `ANALYZE`.
  Analyze(Box<AnalyzeExec>),
}

/// Boxes one child pull.
///
/// The executor tree is recursive, so the compiler would otherwise need an
/// infinitely sized future. Only the hand-off is boxed; the hot loop itself
/// still dispatches through `match self`. `ANALYZE` and the scan variants use
/// the same hand-off because their debug-profile futures are several hundred
/// kilobytes, which would otherwise exceed the default 2 MiB test stack.
pub(crate) type PullFut<'a> = Pin<Box<dyn Future<Output = Result<Option<DataChunk>>> + 'a>>;

pub(crate) fn next_boxed<'a, D: SqlDialect, P: SysViewHostSpi>(
  input: &'a mut PhysExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(input.next_chunk(ctx))
}

impl PhysExec {
  /// Root-only pull applying extended-protocol `max_row` truncation.
  ///
  /// Internal operators pull through [`PhysExec::next_chunk`], which never
  /// touches the portal buffer, so row limits apply to the whole result and
  /// not to an intermediate input of a parent operator.
  pub async fn pull_portal<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if ctx.suspended {
      return Ok(None);
    }
    if let Some(buffer) = ctx.take_portal_buffer() {
      let (chunk, _) = ctx.apply_portal(buffer);
      return if chunk.is_empty() {
        Ok(None)
      } else {
        Ok(Some(chunk))
      };
    }
    let Some(chunk) = self.next_chunk(ctx).await? else {
      return Ok(None);
    };
    let (chunk, _) = ctx.apply_portal(chunk);
    if chunk.is_empty() {
      return Ok(None);
    }
    Ok(Some(chunk))
  }

  /// Pulls the next whole batch, or `None` once the operator is exhausted.
  pub async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    match self {
      Self::SingleRow(exec) => exec.next_chunk(ctx).await,
      Self::Values(exec) => exec.next_chunk(ctx).await,
      Self::Cte(exec) => exec.next_chunk(ctx).await,
      Self::Filter(exec) => exec.next_chunk(ctx).await,
      Self::Project(exec) => exec.next_chunk(ctx).await,
      Self::Limit(exec) => exec.next_chunk(ctx).await,
      Self::Distinct(exec) => exec.next_chunk(ctx).await,
      Self::Sort(exec) => exec.next_chunk(ctx).await,
      Self::HashJoin(exec) => exec.next_chunk(ctx).await,
      Self::PkLookupJoin(exec) => box_pk_lookup(exec, ctx).await,
      Self::MergeJoin(exec) => exec.next_chunk(ctx).await,
      Self::Aggregate(exec) => exec.next_chunk(ctx).await,
      Self::Window(exec) => exec.next_chunk(ctx).await,
      Self::SetOp(exec) => exec.next_chunk(ctx).await,
      Self::Recursive(exec) => exec.next_chunk(ctx).await,
      Self::Subquery(exec) => exec.next_chunk(ctx).await,
      Self::CorrelatedSubquery(exec) => box_correlated(exec, ctx).await,
      Self::LateralJoin(exec) => exec.next_chunk(ctx).await,
      Self::RecursiveCte(exec) => exec.next_chunk(ctx).await,
      Self::Delta(exec) => exec.next_chunk(ctx).await,
      Self::Scan(exec) => exec.next_chunk(ctx).await,
      Self::Insert(exec) => box_insert(exec, ctx).await,
      Self::Update(exec) => box_update(exec, ctx).await,
      Self::Delete(exec) => box_delete(exec, ctx).await,
      Self::Merge(exec) => box_merge(exec, ctx).await,
      Self::Analyze(exec) => box_analyze(exec, ctx).await,
    }
  }

  /// Output schema of the operator.
  pub fn schema(&self) -> &[SqlType] {
    self.out_ty()
  }
}

#[inline(never)]
fn box_insert<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut InsertExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_update<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut UpdateExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_delete<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut DeleteExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_merge<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut MergeExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_analyze<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut AnalyzeExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_correlated<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut CorrelatedSubqueryExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

#[inline(never)]
fn box_pk_lookup<'a, D: SqlDialect, P: SysViewHostSpi>(
  exec: &'a mut PkLookupJoinExec,
  ctx: &'a mut ExecContext<D, P>,
) -> PullFut<'a> {
  Box::pin(exec.next_chunk(ctx))
}

/// One row with no columns, used by `SELECT` without `FROM`.
pub struct SingleRowExec {
  out_ty: Vec<SqlType>,
  emitted: bool,
}

impl SingleRowExec {
  /// Creates the operator.
  pub const fn new(out_ty: Vec<SqlType>) -> Self {
    Self {
      out_ty,
      emitted: false,
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    ctx.checkpoint().await?;
    if self.emitted {
      return Ok(None);
    }
    self.emitted = true;
    let row = vec![OwnedDatum::Null; self.out_ty.len()];
    Ok(Some(DataChunk::from_row_li(
      self.out_ty.clone(),
      vec![row],
    )?))
  }
}

impl ExecutorMeta for SingleRowExec {
  fn name(&self) -> &'static str {
    "SingleRow"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// One data-modifying CTE materialized on first pull and replayed afterwards.
pub struct CteExec {
  inner: Option<Box<PhysExec>>,
  state: Rc<RefCell<Option<Vec<DataRow>>>>,
  out_ty: Vec<SqlType>,
  cursor: usize,
}

impl CteExec {
  /// Creates the operator over the DML plan and its shared row buffer.
  pub fn new(
    inner: Option<Box<PhysExec>>,
    state: Rc<RefCell<Option<Vec<DataRow>>>>,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self {
      inner,
      state,
      out_ty,
      cursor: 0,
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    ctx.checkpoint().await?;
    if self.state.borrow().is_none() {
      let Some(inner) = self.inner.as_mut() else {
        return Ok(None);
      };
      let mut row_li = Vec::new();
      while let Some(chunk) = next_boxed(inner, ctx).await? {
        row_li.extend(chunk.into_row_li());
      }
      *self.state.borrow_mut() = Some(row_li);
    }
    let state = self.state.borrow();
    let Some(row_li) = state.as_ref() else {
      return Ok(None);
    };
    if self.cursor >= row_li.len() {
      return Ok(None);
    }
    let out_li = row_li[self.cursor..].to_vec();
    self.cursor = row_li.len();
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), out_li)?))
  }
}

impl ExecutorMeta for CteExec {
  fn name(&self) -> &'static str {
    "CteScan"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Literal or expression rows.
pub struct ValuesExec {
  out_ty: Vec<SqlType>,
  row_li: Vec<DataRow>,
  expr_row_li: Vec<Vec<ScalarExpr>>,
}

impl ValuesExec {
  /// Creates the operator from already evaluated rows.
  pub fn new(out_ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Self {
    Self {
      out_ty,
      row_li,
      expr_row_li: Vec::new(),
    }
  }

  /// Creates the operator from scalar expressions evaluated on pull.
  pub fn from_expr_li(out_ty: Vec<SqlType>, expr_row_li: Vec<Vec<ScalarExpr>>) -> Self {
    Self {
      out_ty,
      row_li: Vec::new(),
      expr_row_li,
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    ctx.checkpoint().await?;
    if !self.expr_row_li.is_empty() {
      let expr_row_li = take(&mut self.expr_row_li);
      let mut row_li = Vec::with_capacity(expr_row_li.len());
      for expr_row in expr_row_li {
        let mut out = Vec::with_capacity(expr_row.len());
        for expr in &expr_row {
          out.push(eval_row_async(ctx, |ctx| expr.eval_in(&[], ctx)).await?);
        }
        row_li.push(out);
      }
      return Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?));
    }
    if self.row_li.is_empty() {
      return Ok(None);
    }
    let row_li = take(&mut self.row_li);
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
  }
}

impl ExecutorMeta for ValuesExec {
  fn name(&self) -> &'static str {
    "Values"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Row filter with SQL three-valued logic.
pub struct FilterExec {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec>,
  pred: Predicate,
}

impl FilterExec {
  /// Creates the operator.
  pub fn new(input: Box<PhysExec>, pred: Predicate, out_ty: Vec<SqlType>) -> Self {
    Self {
      out_ty,
      input,
      pred,
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    loop {
      ctx.checkpoint().await?;
      let Some(chunk) = next_boxed(&mut self.input, ctx).await? else {
        return Ok(None);
      };
      let row_li = chunk.into_row_li();
      let mut keep = Vec::with_capacity(row_li.len());
      for row in row_li {
        if eval_row_async(ctx, |ctx| self.pred.matches_in(&row, ctx)).await? {
          keep.push(row);
        }
      }
      if !keep.is_empty() {
        return Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), keep)?));
      }
    }
  }
}

impl ExecutorMeta for FilterExec {
  fn name(&self) -> &'static str {
    "Filter"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// One materialized projection column.
enum ProjectColumn {
  /// A scalar value repeated across every expanded row.
  Scalar(OwnedDatum),
  /// Elements of a set-returning expression.
  Spread(Vec<OwnedDatum>),
}

/// Decomposes one unnested array datum into its elements.
///
/// SQL `NULL` and non-array values produce no rows, matching PostgreSQL's
/// `unnest` on a null array.
fn unnest_item_li(value: OwnedDatum) -> Vec<OwnedDatum> {
  match value {
    OwnedDatum::Array(arr) => {
      let view = arr.as_ref();
      (0..view.len())
        .map(|idx| view.get_owned(idx).unwrap_or(OwnedDatum::Null))
        .collect()
    }
    _ => Vec::new(),
  }
}

/// Projection.
pub struct ProjectExec {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec>,
  item_li: Vec<ScalarExpr>,
  has_unnest: bool,
}

impl ProjectExec {
  /// Creates the operator.
  pub fn new(input: Box<PhysExec>, item_li: Vec<ScalarExpr>, out_ty: Vec<SqlType>) -> Self {
    let has_unnest = item_li.iter().any(|item| item.unnest_arg().is_some());
    Self {
      out_ty,
      input,
      item_li,
      has_unnest,
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    ctx.checkpoint().await?;
    let Some(chunk) = next_boxed(&mut self.input, ctx).await? else {
      return Ok(None);
    };
    let mut out = Vec::with_capacity(chunk.row_len());
    for row in chunk.into_row_li() {
      if !self.has_unnest {
        let mut projected = Vec::with_capacity(self.item_li.len());
        for item in &self.item_li {
          projected.push(eval_row_async(ctx, |ctx| item.eval_in(&row, ctx)).await?);
        }
        out.push(projected);
        continue;
      }
      let mut column_li = Vec::with_capacity(self.item_li.len());
      let mut row_cnt = 0usize;
      for item in &self.item_li {
        let value = match item.unnest_arg() {
          Some(inner) => eval_row_async(ctx, |ctx| inner.eval_in(&row, ctx)).await?,
          None => eval_row_async(ctx, |ctx| item.eval_in(&row, ctx)).await?,
        };
        if item.unnest_arg().is_some() {
          let item_li = unnest_item_li(value);
          row_cnt = row_cnt.max(item_li.len());
          column_li.push(ProjectColumn::Spread(item_li));
        } else {
          column_li.push(ProjectColumn::Scalar(value));
        }
      }
      for index in 0..row_cnt {
        let mut projected = Vec::with_capacity(column_li.len());
        for column in &column_li {
          projected.push(match column {
            ProjectColumn::Scalar(value) => value.clone(),
            ProjectColumn::Spread(item_li) => {
              item_li.get(index).cloned().unwrap_or(OwnedDatum::Null)
            }
          });
        }
        out.push(projected);
      }
    }
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), out)?))
  }
}

impl ExecutorMeta for ProjectExec {
  fn name(&self) -> &'static str {
    "Project"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Row limit with an optional offset.
pub struct LimitExec {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec>,
  limit: usize,
  offset: usize,
  skipped: usize,
  emitted: usize,
}

impl LimitExec {
  /// Creates the operator.
  pub const fn new(
    input: Box<PhysExec>,
    out_ty: Vec<SqlType>,
    limit: usize,
    offset: usize,
  ) -> Self {
    Self {
      out_ty,
      input,
      limit,
      offset,
      skipped: 0,
      emitted: 0,
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    while self.emitted < self.limit {
      ctx.checkpoint().await?;
      let Some(mut chunk) = next_boxed(&mut self.input, ctx).await? else {
        return Ok(None);
      };
      if self.skipped < self.offset {
        let remaining = self.offset - self.skipped;
        if let Some(head) = chunk.split_off_front(remaining)? {
          self.skipped += head.row_len();
        }
        if self.skipped < self.offset {
          continue;
        }
      }
      let allowed = self.limit - self.emitted;
      if chunk.row_len() > allowed {
        chunk.truncate(allowed);
      }
      self.emitted += chunk.row_len();
      if chunk.is_empty() {
        continue;
      }
      return Ok(Some(chunk));
    }
    Ok(None)
  }
}

impl ExecutorMeta for LimitExec {
  fn name(&self) -> &'static str {
    "Limit"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Exact duplicate removal over the key columns.
///
/// `xor_filter` is never used here: a false positive would delete a unique row.
pub struct DistinctExec {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec>,
  key_col_li: Vec<usize>,
  seen: HashSet<Vec<u8>>,
  pending: Vec<DataRow>,
  done: bool,
}

impl DistinctExec {
  /// Creates the operator.
  pub fn new(input: Box<PhysExec>, out_ty: Vec<SqlType>, key_col_li: Vec<usize>) -> Self {
    Self {
      out_ty,
      input,
      key_col_li,
      seen: HashSet::default(),
      pending: Vec::new(),
      done: false,
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    while !self.done {
      ctx.checkpoint().await?;
      let Some(chunk) = next_boxed(&mut self.input, ctx).await? else {
        self.done = true;
        break;
      };
      for row in chunk.into_row_li() {
        let key = row_key(&row, &self.key_col_li)?;
        if self.seen.insert(key) {
          self.pending.push(row);
          if self.pending.len() >= DEFAULT_CHUNK_ROW_CNT {
            let row_li = take(&mut self.pending);
            return Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?));
          }
        }
      }
    }
    if self.pending.is_empty() {
      return Ok(None);
    }
    let row_li = take(&mut self.pending);
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
  }
}

impl ExecutorMeta for DistinctExec {
  fn name(&self) -> &'static str {
    "Distinct"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Appends one key value in canonical hash-table encoding.
trait KeySink {
  fn clear_buf(&mut self);
  fn push_byte(&mut self, b: u8);
  fn extend_slice(&mut self, slice: &[u8]);
}

impl KeySink for Vec<u8> {
  #[inline]
  fn clear_buf(&mut self) {
    self.clear();
  }
  #[inline]
  fn push_byte(&mut self, b: u8) {
    self.push(b);
  }
  #[inline]
  fn extend_slice(&mut self, slice: &[u8]) {
    self.extend_from_slice(slice);
  }
}

impl KeySink for SmallVec<[u8; 32]> {
  #[inline]
  fn clear_buf(&mut self) {
    self.clear();
  }
  #[inline]
  fn push_byte(&mut self, b: u8) {
    self.push(b);
  }
  #[inline]
  fn extend_slice(&mut self, slice: &[u8]) {
    self.extend_from_slice(slice);
  }
}

#[inline]
fn append_canonical_key<S: KeySink>(value: &OwnedDatum, out: &mut S) {
  let raw = canonical_encode(value, SqlType::Unknown).unwrap_or_default();
  out.extend_slice(&(raw.len() as u32).to_le_bytes());
  out.extend_slice(&raw);
  out.push_byte(u8::from(value.is_null()));
}

fn encode_row_key_into_sink<S: KeySink>(
  row: &[OwnedDatum],
  key_col_li: &[usize],
  out: &mut S,
) -> Result<()> {
  out.clear_buf();
  for col in key_col_li {
    let value = row.get(*col).unwrap_or(&OwnedDatum::Null);
    append_canonical_key(value, out);
  }
  Ok(())
}

/// Encodes selected key columns into `out` (cleared first), reusing caller capacity.
pub(crate) fn encode_row_key_into(
  row: &[OwnedDatum],
  key_col_li: &[usize],
  out: &mut Vec<u8>,
) -> Result<()> {
  encode_row_key_into_sink(row, key_col_li, out)
}

/// Encodes selected key columns into an inline small byte buffer without heap allocation for <= 32B keys.
pub(crate) fn encode_row_key_into_small(
  row: &[OwnedDatum],
  key_col_li: &[usize],
  out: &mut SmallVec<[u8; 32]>,
) -> Result<()> {
  encode_row_key_into_sink(row, key_col_li, out)
}

/// Encodes selected key columns into an exact hash key.
pub fn row_key(row: &[OwnedDatum], key_col_li: &[usize]) -> Result<Vec<u8>> {
  let mut out = Vec::with_capacity(key_col_li.len() * 16);
  encode_row_key_into(row, key_col_li, &mut out)?;
  Ok(out)
}

/// One sort key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SortKeySpec {
  /// Column slot.
  pub col: usize,
  /// Direction.
  pub dir: SortDir,
  /// Null placement.
  pub null_order: NullOrder,
}

impl SortKeySpec {
  /// Resolves a server-default null placement from the dialect policy.
  #[must_use]
  pub fn resolved<D: SqlDialect>(mut self) -> Self {
    if self.null_order == NullOrder::Default {
      self.null_order = default_null_order::<D>(self.dir);
    }
    self
  }

  /// Builds an ascending `NULLS LAST` key.
  pub const fn asc(col: usize) -> Self {
    Self {
      col,
      dir: SortDir::Asc,
      null_order: NullOrder::Last,
    }
  }

  /// Builds a descending `NULLS LAST` key.
  pub const fn desc(col: usize) -> Self {
    Self {
      col,
      dir: SortDir::Desc,
      null_order: NullOrder::Last,
    }
  }
}

/// Server-default null placement for one direction.
pub const fn default_null_order<D: SqlDialect>(dir: SortDir) -> NullOrder {
  let order = match dir {
    SortDir::Desc => D::DESC_DEFAULT_NULLS,
    SortDir::Asc | SortDir::Default => D::ASC_DEFAULT_NULLS,
  };
  match order {
    NullsOrder::First => NullOrder::First,
    NullsOrder::Last => NullOrder::Last,
  }
}

/// Compares two rows under `key_li`.
///
/// PostgreSQL places `NULL` last for ascending order and first for descending
/// order unless `NULLS FIRST`/`NULLS LAST` overrides it.
pub fn cmp_row(left: &[OwnedDatum], right: &[OwnedDatum], key_li: &[SortKeySpec]) -> Ordering {
  for key in key_li {
    let left_value = left.get(key.col).unwrap_or(&OwnedDatum::Null);
    let right_value = right.get(key.col).unwrap_or(&OwnedDatum::Null);
    let order = match (left_value.is_null(), right_value.is_null()) {
      (true, true) => Ordering::Equal,
      (true, false) => match key.null_order {
        NullOrder::First => Ordering::Less,
        NullOrder::Last => Ordering::Greater,
        NullOrder::Default => match key.dir {
          SortDir::Desc => Ordering::Less,
          SortDir::Asc | SortDir::Default => Ordering::Greater,
        },
      },
      (false, true) => match key.null_order {
        NullOrder::First => Ordering::Greater,
        NullOrder::Last => Ordering::Less,
        NullOrder::Default => match key.dir {
          SortDir::Desc => Ordering::Greater,
          SortDir::Asc | SortDir::Default => Ordering::Less,
        },
      },
      (false, false) => {
        let order = cmp_datum(left_value, right_value);
        if key.dir == SortDir::Desc {
          order.reverse()
        } else {
          order
        }
      }
    };
    if order != Ordering::Equal {
      return order;
    }
  }
  Ordering::Equal
}

/// One streaming sort cursor over a materialized run.
struct SortCursor {
  row_li: Vec<DataRow>,
  pos: usize,
}

/// One min-heap element: the current row of one sort cursor.
struct HeapItem {
  row: DataRow,
  cursor: usize,
  key_li: Rc<[SortKeySpec]>,
}

impl Ord for HeapItem {
  fn cmp(&self, other: &Self) -> Ordering {
    cmp_row(&other.row, &self.row, &self.key_li).then_with(|| other.cursor.cmp(&self.cursor))
  }
}

impl PartialOrd for HeapItem {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Eq for HeapItem {}

impl PartialEq for HeapItem {
  fn eq(&self, other: &Self) -> bool {
    self.cmp(other) == Ordering::Equal
  }
}

/// One row retained by a bounded top-N heap; the greatest row is evicted.
struct TopItem {
  row: DataRow,
  key_li: Rc<[SortKeySpec]>,
}

impl Ord for TopItem {
  fn cmp(&self, other: &Self) -> Ordering {
    cmp_row(&self.row, &other.row, &self.key_li)
  }
}

impl PartialOrd for TopItem {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Eq for TopItem {}

impl PartialEq for TopItem {
  fn eq(&self, other: &Self) -> bool {
    self.cmp(other) == Ordering::Equal
  }
}

/// External merge sort.
///
/// Sorted runs are written once memory crosses the effective `work_mem`, then
/// merged pairwise (bounded fan-in) until at most two runs remain. The final
/// runs are consumed through a min-heap, so the sorted result is emitted batch
/// by batch instead of being materialized.
pub struct SortedExec {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec>,
  key_li: Vec<SortKeySpec>,
  spill: Option<SpillManager<SpillBackend>>,
  work_mem: usize,
  initialized: bool,
  mem_row_li: Vec<DataRow>,
  mem_cursor: usize,
  cursor_li: Vec<SortCursor>,
  heap: BinaryHeap<HeapItem>,
  /// Optional top-N bound; `None` keeps every row.
  limit: Option<usize>,
}

impl SortedExec {
  /// Creates the operator.
  pub fn new(input: Box<PhysExec>, out_ty: Vec<SqlType>, key_li: Vec<SortKeySpec>) -> Self {
    Self {
      out_ty,
      input,
      key_li,
      spill: None,
      work_mem: 8 * 1024 * 1024,
      initialized: false,
      mem_row_li: Vec::new(),
      mem_cursor: 0,
      cursor_li: Vec::new(),
      heap: BinaryHeap::new(),
      limit: None,
    }
  }

  /// Resolves server-default null placement from the dialect policy.
  #[must_use]
  pub fn with_dialect<D: SqlDialect>(mut self) -> Self {
    for key in &mut self.key_li {
      *key = key.resolved::<D>();
    }
    self
  }

  /// Keeps only the first `limit` rows after sorting, using a bounded heap.
  pub const fn with_limit(mut self, limit: usize) -> Self {
    self.limit = Some(limit);
    self
  }

  /// Replaces the memory budget of the external sort.
  pub const fn with_work_mem(mut self, work_mem: usize) -> Self {
    self.work_mem = work_mem;
    self
  }

  /// Uses a disk-backed spill device instead of the in-memory default.
  pub fn with_spill(mut self, spill: SpillManager<SpillBackend>) -> Self {
    self.spill = Some(spill);
    self
  }

  /// Digest filter of one sorted run.
  ///
  /// The memcomparable digest is only monotone for ascending keys, so a sort
  /// with any descending key drops the filter instead of risking a false
  /// negative.
  fn run_filter(&self) -> RunFilterKind {
    if self.key_li.is_empty() || self.key_li.iter().any(|key| key.dir == SortDir::Desc) {
      RunFilterKind::None
    } else {
      RunFilterKind::Sorted {
        key_col_li: self.key_li.iter().map(|key| key.col).collect(),
      }
    }
  }

  async fn initialize<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    if let Some(limit) = self.limit {
      let key_li: Rc<[SortKeySpec]> = Rc::from(self.key_li.as_slice());
      // A query may ask for an enormous LIMIT; preallocating that many heap
      // slots overflows the allocator, while the heap still grows on demand.
      let mut top: BinaryHeap<TopItem> =
        BinaryHeap::with_capacity(limit.min(TOP_PREALLOC_MAX).saturating_add(1));
      while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
        ctx.checkpoint().await?;
        for row in chunk.into_row_li() {
          if top.len() < limit {
            top.push(TopItem {
              row,
              key_li: Rc::clone(&key_li),
            });
          } else if let Some(greatest) = top.peek()
            && cmp_row(&row, &greatest.row, &key_li) == Ordering::Less
          {
            top.pop();
            top.push(TopItem {
              row,
              key_li: Rc::clone(&key_li),
            });
          }
        }
      }
      let mut row_li: Vec<DataRow> = top.drain().map(|item| item.row).collect();
      sort_row_li(&mut row_li, &self.key_li);
      self.mem_row_li = row_li;
      self.initialized = true;
      return Ok(());
    }
    let work_mem = self.work_mem.min(ctx.work_mem).max(1);
    let run_budget = (work_mem / MERGE_FAN_IN).max(1);
    let mut manager = self
      .spill
      .take()
      .unwrap_or_else(|| SpillManager::new(SpillBackend::Mem(MemSpillDevice::new()), work_mem));
    let mut pending: Vec<DataRow> = Vec::new();
    let mut pending_byte = 0usize;
    while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
      ctx.checkpoint().await?;
      for row in chunk.into_row_li() {
        pending_byte += estimate_row_byte(&row);
        pending.push(row);
        if pending_byte > run_budget {
          sort_row_li(&mut pending, &self.key_li);
          self
            .flush_run(&mut manager, take(&mut pending), ctx)
            .await?;
          pending_byte = 0;
        }
      }
    }
    sort_row_li(&mut pending, &self.key_li);
    if manager.run_cnt() == 0 {
      self.mem_row_li = pending;
      self.initialized = true;
      return Ok(());
    }
    if !pending.is_empty() {
      self.flush_run(&mut manager, pending, ctx).await?;
    }
    self.reduce_run(&mut manager, ctx).await?;
    self.load_heap(&mut manager, ctx).await?;
    manager.clear();
    self.initialized = true;
    Ok(())
  }

  async fn flush_run<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    manager: &mut SpillManager<SpillBackend>,
    row_li: Vec<DataRow>,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let chunk = DataChunk::from_row_li(self.out_ty.clone(), row_li)?;
    manager.write_run(0, &chunk, self.run_filter(), ctx).await?;
    Ok(())
  }

  /// Merges runs pairwise until at most [`MERGE_FAN_IN`] remain.
  async fn reduce_run<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    manager: &mut SpillManager<SpillBackend>,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    while manager.run_cnt() > MERGE_FAN_IN {
      let id_li: Vec<u64> = manager.run_li().iter().map(|run| run.id).collect();
      let mut next_id_li = Vec::new();
      for group in id_li.chunks(MERGE_FAN_IN) {
        if group.len() == 1 {
          if let Some(id) = group.first() {
            next_id_li.push(*id);
          }
          continue;
        }
        let mut source_li = Vec::new();
        for id in group {
          if let Some(chunk) = manager.read_run(*id, &self.out_ty, None, ctx).await? {
            source_li.push(chunk.into_row_li());
          }
        }
        let merged = merge_sorted_row_li(source_li, &self.key_li);
        let new_id = {
          let chunk = DataChunk::from_row_li(self.out_ty.clone(), merged)?;
          manager.write_run(0, &chunk, self.run_filter(), ctx).await?
        };
        for id in group {
          manager.drop_run(*id);
        }
        next_id_li.push(new_id);
      }
      if next_id_li.len() >= id_li.len() {
        return Err(Error::WorkMemExceeded);
      }
    }
    Ok(())
  }

  async fn load_heap<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    manager: &mut SpillManager<SpillBackend>,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let id_li: Vec<u64> = manager.run_li().iter().map(|run| run.id).collect();
    let key_li: Rc<[SortKeySpec]> = Rc::from(self.key_li.as_slice());
    for id in id_li {
      let Some(chunk) = manager.read_run(id, &self.out_ty, None, ctx).await? else {
        continue;
      };
      let row_li = chunk.into_row_li();
      let cursor = self.cursor_li.len();
      if let Some(first) = row_li.first().cloned() {
        self.heap.push(HeapItem {
          row: first,
          cursor,
          key_li: Rc::clone(&key_li),
        });
      }
      self.cursor_li.push(SortCursor { row_li, pos: 0 });
    }
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if !self.initialized {
      self.initialize(ctx).await?;
    }
    ctx.checkpoint().await?;
    if !self.mem_row_li.is_empty() {
      if self.mem_cursor >= self.mem_row_li.len() {
        return Ok(None);
      }
      let end = (self.mem_cursor + DEFAULT_CHUNK_ROW_CNT).min(self.mem_row_li.len());
      let mut row_li = Vec::with_capacity(end - self.mem_cursor);
      for row in &mut self.mem_row_li[self.mem_cursor..end] {
        row_li.push(take(row));
      }
      self.mem_cursor = end;
      return Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?));
    }
    let mut row_li = Vec::with_capacity(DEFAULT_CHUNK_ROW_CNT);
    while row_li.len() < DEFAULT_CHUNK_ROW_CNT {
      let Some(item) = self.heap.pop() else {
        break;
      };
      row_li.push(item.row);
      if let Some(cursor) = self.cursor_li.get_mut(item.cursor) {
        cursor.pos = cursor.pos.saturating_add(1);
        if let Some(row) = cursor.row_li.get(cursor.pos).cloned() {
          self.heap.push(HeapItem {
            row,
            cursor: item.cursor,
            key_li: item.key_li,
          });
        }
      }
    }
    if row_li.is_empty() {
      return Ok(None);
    }
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
  }
}

impl ExecutorMeta for SortedExec {
  fn name(&self) -> &'static str {
    "Sort"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

fn estimate_row_byte(row: &[OwnedDatum]) -> usize {
  let base = row.len().saturating_mul(size_of::<OwnedDatum>()) + 24;
  let heap: usize = row
    .iter()
    .map(|value| match value {
      OwnedDatum::Text(v) => v.len(),
      OwnedDatum::Bytea(v) => v.len(),
      OwnedDatum::Jsonb(v) => v.len(),
      OwnedDatum::Array(v) => v.as_bytes().len(),
      OwnedDatum::Vector(v) => v.len().saturating_mul(4),
      OwnedDatum::Numeric(PgNumeric::Big(_)) => 64,
      _ => 0,
    })
    .sum();
  base.saturating_add(heap)
}

fn sort_row_li(row_li: &mut [DataRow], key_li: &[SortKeySpec]) {
  row_li.sort_by(|left, right| cmp_row(left, right, key_li));
}

/// K-way merge of already sorted sequences.
fn merge_sorted_row_li(source_li: Vec<Vec<DataRow>>, key_li: &[SortKeySpec]) -> Vec<DataRow> {
  let mut cursor_li = vec![0usize; source_li.len()];
  let mut out = Vec::new();
  loop {
    let mut best: Option<usize> = None;
    for (index, source) in source_li.iter().enumerate() {
      let cursor = cursor_li.get(index).copied().unwrap_or(0);
      let Some(row) = source.get(cursor) else {
        continue;
      };
      match best {
        Some(current) => {
          let current_row = source_li
            .get(current)
            .and_then(|source| source.get(cursor_li.get(current).copied().unwrap_or(0)));
          if let Some(current_row) = current_row
            && cmp_row(row, current_row, key_li) == Ordering::Less
          {
            best = Some(index);
          }
        }
        None => best = Some(index),
      }
    }
    let Some(best) = best else {
      break;
    };
    let cursor = cursor_li.get_mut(best).map_or(0, |cursor| {
      let current = *cursor;
      *cursor += 1;
      current
    });
    if let Some(row) = source_li.get(best).and_then(|source| source.get(cursor)) {
      out.push(row.clone());
    }
  }
  out
}

/// Join kind of the executor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinKind {
  /// Inner join.
  Inner,
  /// Left outer join.
  Left,
  /// Right outer join.
  Right,
  /// Full outer join.
  Full,
  /// Semi join.
  Semi,
  /// Anti join (`NOT EXISTS` semantics: unmatched left rows pass even if build has `NULL`).
  Anti,
  /// Anti join with `NOT IN` three-valued semantics.
  AntiNullAware,
  /// Cross product.
  Cross,
}

/// Empty sentinel inside intrusive hash-join chains.
const EMPTY_CHAIN: u32 = u32::MAX;

/// Hash join with build/probe swap, runtime filter and exact bucket probing.
///
/// Build rows stay resident while they fit in `work_mem`. Beyond that the
/// operator switches to Grace hash partitioning: both sides are partitioned
/// on the canonical join hash, each partition is probed independently, and a
/// partition whose build side still exceeds `work_mem` falls back to a block
/// nested loop instead of recursively spilling without bound.
pub struct HashJoinExec {
  out_ty: Vec<SqlType>,
  build: Box<PhysExec>,
  probe: Box<PhysExec>,
  build_key_li: Vec<ScalarExpr>,
  probe_key_li: Vec<ScalarExpr>,
  kind: JoinKind,
  build_width: usize,
  probe_width: usize,
  key_ty_li: Vec<SqlType>,
  residual: Option<Predicate>,
  collation_is_binary: bool,
  work_mem: usize,
  build_row_li: Vec<DataRow>,
  bucket_head: HashMap<u64, (u32, u32)>,
  bucket_next: Vec<u32>,
  filter: Option<RuntimeFilter>,
  matched: Vec<bool>,
  initialized: bool,
  emitted_unmatched: bool,
  build_has_null: bool,
  grace_output: Vec<DataRow>,
  grace_cursor: usize,
  grace: bool,
  spill: Option<SpillManager<SpillBackend>>,
  probe_spill: Option<SpillManager<SpillBackend>>,
}

impl HashJoinExec {
  /// Creates the operator.
  pub fn new(
    build: Box<PhysExec>,
    probe: Box<PhysExec>,
    build_key_li: Vec<ScalarExpr>,
    probe_key_li: Vec<ScalarExpr>,
    kind: JoinKind,
    out_ty: Vec<SqlType>,
  ) -> Self {
    let build_width = build.schema().len();
    let probe_width = probe.schema().len();
    let key_ty_li = key_type_li(&build_key_li, build.schema());
    Self {
      out_ty,
      build,
      probe,
      build_key_li,
      probe_key_li,
      kind,
      build_width,
      probe_width,
      key_ty_li,
      residual: None,
      collation_is_binary: true,
      work_mem: 64 * 1024 * 1024,
      build_row_li: Vec::new(),
      bucket_head: HashMap::default(),
      bucket_next: Vec::new(),
      filter: None,
      matched: Vec::new(),
      initialized: false,
      emitted_unmatched: false,
      build_has_null: false,
      grace_output: Vec::new(),
      grace_cursor: 0,
      grace: false,
      spill: None,
      probe_spill: None,
    }
  }

  /// Uses a caller-provided device for Grace build partitions.
  pub fn with_spill(mut self, spill: SpillManager<SpillBackend>) -> Self {
    self.spill = Some(spill);
    self
  }

  /// Uses a caller-provided device for Grace probe partitions.
  pub fn with_probe_spill(mut self, probe_spill: SpillManager<SpillBackend>) -> Self {
    self.probe_spill = Some(probe_spill);
    self
  }

  /// Attaches the non-equi `ON` conjuncts, evaluated on `probe || build`.
  pub fn with_residual(mut self, residual: Predicate) -> Self {
    self.residual = Some(residual);
    self
  }

  /// Marks the join key collation as non-binary, disabling the runtime filter.
  pub const fn with_collation_is_binary(mut self, collation_is_binary: bool) -> Self {
    self.collation_is_binary = collation_is_binary;
    self
  }

  /// Replaces the build-side memory budget.
  pub const fn with_work_mem(mut self, work_mem: usize) -> Self {
    self.work_mem = work_mem;
    self
  }

  async fn initialize<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let work_mem = self.work_mem.min(ctx.work_mem).max(1);
    self.work_mem = work_mem;
    let mut build_byte = 0usize;
    let mut grace_build: Option<SpillManager<SpillBackend>> = None;
    while let Some(chunk) = next_boxed(&mut self.build, ctx).await? {
      ctx.checkpoint().await?;
      let row_li = chunk.into_row_li();
      if grace_build.is_none() {
        let incoming_byte: usize = row_li.iter().map(|row| estimate_row_byte(row)).sum();
        if build_byte.saturating_add(incoming_byte) <= work_mem {
          build_byte = build_byte.saturating_add(incoming_byte);
          self.absorb_build(row_li)?;
          continue;
        }
        let mut manager = self
          .spill
          .take()
          .unwrap_or_else(|| SpillManager::new(SpillBackend::Mem(MemSpillDevice::new()), work_mem));
        manager = manager.with_collation_is_binary(self.collation_is_binary);
        let accumulated = take(&mut self.build_row_li);
        self.partition_build(&mut manager, accumulated, ctx).await?;
        self.partition_build(&mut manager, row_li, ctx).await?;
        grace_build = Some(manager);
        continue;
      }
      let manager = grace_build.as_mut().ok_or(Error::WorkMemExceeded)?;
      self.partition_build(manager, row_li, ctx).await?;
    }
    if let Some(mut build_spill) = grace_build {
      self.grace = true;
      self.grace_probe(&mut build_spill, ctx).await?;
      build_spill.clear();
      self.initialized = true;
      return Ok(());
    }
    let key_li: Vec<OwnedDatum> = self
      .build_row_li
      .iter()
      .filter_map(|row| {
        self
          .build_key_li
          .first()
          .and_then(|key| key.eval_in(row, ctx).ok())
          .filter(|value| !value.is_null())
      })
      .collect();
    self.filter = Some(RuntimeFilter::build_with_null(
      &key_li,
      self.key_ty_li.first().copied().unwrap_or(SqlType::Unknown),
      self.collation_is_binary,
      self.build_has_null,
    ));
    self.matched = vec![false; self.build_row_li.len()];
    self.initialized = true;
    Ok(())
  }

  /// Absorbs build rows into the exact in-memory bucket map using intrusive flat chains.
  fn absorb_build(&mut self, row_li: Vec<DataRow>) -> Result<()> {
    for row in row_li {
      let idx = u32::try_from(self.build_row_li.len()).map_err(|_| Error::WorkMemExceeded)?;
      let hash = self.hash_of(&row, &self.build_key_li)?;
      match hash {
        Some(hash) => {
          push_hash_chain(&mut self.bucket_head, &mut self.bucket_next, hash, idx);
        }
        None => {
          self.build_has_null = true;
          self.bucket_next.push(EMPTY_CHAIN);
        }
      }
      self.build_row_li.push(row);
    }
    Ok(())
  }

  /// Writes build rows into their Grace partition.
  async fn partition_build<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    manager: &mut SpillManager<SpillBackend>,
    row_li: Vec<DataRow>,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let mut part_li: Vec<Vec<DataRow>> = vec![Vec::new(); usize::from(GRACE_PART_CNT) + 1];
    for row in row_li {
      let part = match self.hash_of(&row, &self.build_key_li)? {
        Some(hash) => (hash % u64::from(GRACE_PART_CNT)) as u16,
        None => {
          self.build_has_null = true;
          GRACE_NULL_PART
        }
      };
      if let Some(slot) = part_li.get_mut(usize::from(part)) {
        slot.push(row);
      }
    }
    let schema = self.build.schema().to_vec();
    for (part, row_li) in part_li.into_iter().enumerate() {
      if row_li.is_empty() {
        continue;
      }
      let chunk = DataChunk::from_row_li(schema.clone(), row_li)?;
      if let Ok(part) = u16::try_from(part) {
        manager
          .write_run(part, &chunk, RunFilterKind::None, ctx)
          .await?;
      }
    }
    Ok(())
  }

  /// Partitions and probes the probe side, building the full output up front.
  async fn grace_probe<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    build_spill: &mut SpillManager<SpillBackend>,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let mut probe_spill = self.probe_spill.take().unwrap_or_else(|| {
      SpillManager::new(SpillBackend::Mem(MemSpillDevice::new()), self.work_mem)
    });
    while let Some(chunk) = next_boxed(&mut self.probe, ctx).await? {
      ctx.checkpoint().await?;
      let row_li = chunk.into_row_li();
      let mut part_li: Vec<Vec<DataRow>> = vec![Vec::new(); usize::from(GRACE_PART_CNT) + 1];
      for row in row_li {
        let part = match self.hash_of(&row, &self.probe_key_li)? {
          Some(hash) => (hash % u64::from(GRACE_PART_CNT)) as u16,
          None => GRACE_NULL_PART,
        };
        if let Some(slot) = part_li.get_mut(usize::from(part)) {
          slot.push(row);
        }
      }
      let schema = self.probe.schema().to_vec();
      for (part, row_li) in part_li.into_iter().enumerate() {
        if row_li.is_empty() {
          continue;
        }
        let chunk = DataChunk::from_row_li(schema.clone(), row_li)?;
        if let Ok(part) = u16::try_from(part) {
          probe_spill
            .write_run(part, &chunk, RunFilterKind::None, ctx)
            .await?;
        }
      }
    }
    if self.kind == JoinKind::AntiNullAware && self.build_has_null {
      probe_spill.clear();
      return Ok(());
    }
    let build_schema = self.build.schema().to_vec();
    let probe_schema = self.probe.schema().to_vec();
    let mut part = 0u16;
    while part <= GRACE_NULL_PART {
      ctx.checkpoint().await?;
      let build_chunk_li = build_spill
        .read_part(part, &build_schema, None, ctx)
        .await?;
      let probe_chunk_li = probe_spill
        .read_part(part, &probe_schema, None, ctx)
        .await?;
      self
        .join_part(part, build_chunk_li, probe_chunk_li, ctx)
        .await?;
      part = part.saturating_add(1);
    }
    probe_spill.clear();
    Ok(())
  }

  /// Joins one Grace partition.
  async fn join_part<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    part: u16,
    build_chunk_li: Vec<DataChunk>,
    probe_chunk_li: Vec<DataChunk>,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let mut build_row_li: Vec<DataRow> = Vec::new();
    let mut build_byte = 0usize;
    for chunk in build_chunk_li {
      for row in chunk.into_row_li() {
        build_byte = build_byte.saturating_add(estimate_row_byte(&row));
        build_row_li.push(row);
      }
    }
    let mut probe_row_li: Vec<DataRow> = Vec::new();
    for chunk in probe_chunk_li {
      probe_row_li.extend(chunk.into_row_li());
    }
    let mut matched = vec![false; build_row_li.len()];
    let fits = part != GRACE_NULL_PART && build_byte <= self.work_mem.max(1);
    let mut bucket_head: HashMap<u64, (u32, u32)> = HashMap::default();
    let mut bucket_next: Vec<u32> = Vec::with_capacity(if fits { build_row_li.len() } else { 0 });
    if fits {
      for (index, row) in build_row_li.iter().enumerate() {
        let idx = u32::try_from(index).unwrap_or(EMPTY_CHAIN - 1);
        if let Some(hash) = self.hash_of(row, &self.build_key_li)? {
          push_hash_chain(&mut bucket_head, &mut bucket_next, hash, idx);
        } else {
          bucket_next.push(EMPTY_CHAIN);
        }
      }
    }
    let mut probe_found = vec![false; probe_row_li.len()];
    let mut probe_null_li = vec![false; probe_row_li.len()];
    for (probe_index, probe_row) in probe_row_li.iter().enumerate() {
      if probe_index % DEFAULT_CHUNK_ROW_CNT == 0 {
        ctx.checkpoint().await?;
      }
      let hash = self.hash_of(probe_row, &self.probe_key_li)?;
      if part == GRACE_NULL_PART || hash.is_none() {
        // A `NULL` join key never matches; outer emission happens once below,
        // and an anti join must not treat it as a true `NOT IN`.
        if let Some(slot) = probe_null_li.get_mut(probe_index) {
          *slot = true;
        }
        continue;
      }
      let Some(hash) = hash else {
        continue;
      };
      if fits {
        if let Some(&(mut cursor, _)) = bucket_head.get(&hash) {
          while cursor != EMPTY_CHAIN {
            let index = cursor as usize;
            cursor = bucket_next.get(index).copied().unwrap_or(EMPTY_CHAIN);
            let Some(build_row) = build_row_li.get(index) else {
              continue;
            };
            if !self.keys_equal(probe_row, build_row)? {
              continue;
            }
            let row = self.join_row(probe_row, Some(build_row));
            if let Some(residual) = &self.residual
              && !residual.matches_in(&row, ctx)?
            {
              continue;
            }
            if let Some(slot) = matched.get_mut(index) {
              *slot = true;
            }
            if let Some(slot) = probe_found.get_mut(probe_index) {
              *slot = true;
            }
            if !matches!(
              self.kind,
              JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware
            ) {
              self.grace_output.push(row);
            }
            if matches!(
              self.kind,
              JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware
            ) {
              break;
            }
          }
        }
      } else {
        // Skew guard: the partition did not shrink below `work_mem`, so stop
        // partitioning and use a block nested loop over the resident block.
        for (index, build_row) in build_row_li.iter().enumerate() {
          if !self.keys_equal(probe_row, build_row)? {
            continue;
          }
          let row = self.join_row(probe_row, Some(build_row));
          if let Some(residual) = &self.residual
            && !residual.matches_in(&row, ctx)?
          {
            continue;
          }
          if let Some(slot) = matched.get_mut(index) {
            *slot = true;
          }
          if let Some(slot) = probe_found.get_mut(probe_index) {
            *slot = true;
          }
          if !matches!(
            self.kind,
            JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware
          ) {
            self.grace_output.push(row);
          }
          if matches!(
            self.kind,
            JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware
          ) {
            break;
          }
        }
      }
    }
    for (probe_index, probe_row) in probe_row_li.iter().enumerate() {
      let found = probe_found.get(probe_index).copied().unwrap_or(false);
      let is_null = probe_null_li.get(probe_index).copied().unwrap_or(false);
      match self.kind {
        JoinKind::Semi if found => self.grace_output.push(probe_row.clone()),
        JoinKind::Anti if !found => self.grace_output.push(probe_row.clone()),
        JoinKind::AntiNullAware if !found && !is_null => self.grace_output.push(probe_row.clone()),
        JoinKind::Left | JoinKind::Full if !found => {
          let row = self.join_row(probe_row, None);
          self.grace_output.push(row);
        }
        _ => {}
      }
    }
    if matches!(self.kind, JoinKind::Right | JoinKind::Full) {
      for (index, row) in build_row_li.iter().enumerate() {
        if !matched.get(index).copied().unwrap_or(false) {
          let mut joined = vec![OwnedDatum::Null; self.probe_width];
          joined.extend(row.iter().cloned());
          self.grace_output.push(joined);
        }
      }
    }
    Ok(())
  }

  fn hash_of(&self, row: &[OwnedDatum], key_li: &[ScalarExpr]) -> Result<Option<u64>> {
    let mut out = Vec::with_capacity(key_li.len() * 16);
    for (idx, key) in key_li.iter().enumerate() {
      let value = key.eval(row)?;
      if value.is_null() {
        return Ok(None);
      }
      let key_ty = self.key_ty_li.get(idx).copied().unwrap_or(SqlType::Unknown);
      let raw = canonical_encode(&value, key_ty).unwrap_or_default();
      out.extend_from_slice(&(raw.len() as u32).to_le_bytes());
      out.extend_from_slice(&raw);
    }
    Ok(Some(ihash::hash64(&out)))
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if !self.initialized {
      self.initialize(ctx).await?;
    }
    if self.grace {
      if self.grace_cursor >= self.grace_output.len() {
        return Ok(None);
      }
      let end = (self.grace_cursor + DEFAULT_CHUNK_ROW_CNT).min(self.grace_output.len());
      let mut row_li = Vec::with_capacity(end - self.grace_cursor);
      for row in &mut self.grace_output[self.grace_cursor..end] {
        row_li.push(take(row));
      }
      self.grace_cursor = end;
      return Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?));
    }
    if self.kind == JoinKind::AntiNullAware && self.build_has_null {
      // `NOT IN` over a build side containing NULL is never TRUE.
      return Ok(None);
    }
    while let Some(chunk) = next_boxed(&mut self.probe, ctx).await? {
      ctx.checkpoint().await?;
      let mut out = Vec::new();
      for probe_row in chunk.into_row_li() {
        let hash = self.hash_of(&probe_row, &self.probe_key_li)?;
        let Some(hash) = hash else {
          match self.kind {
            JoinKind::Left | JoinKind::Full => out.push(self.join_row(&probe_row, None)),
            JoinKind::Anti => out.push(probe_row),
            // `NULL NOT IN (non-empty)` is UNKNOWN, not TRUE; only an empty
            // build lets a `NULL` probe pass an anti join.
            JoinKind::AntiNullAware if self.build_row_li.is_empty() => out.push(probe_row),
            _ => {}
          }
          continue;
        };
        if let Some(filter) = &self.filter
          && !(self.kind == JoinKind::AntiNullAware && filter.forbids_anti_shortcut())
        {
          let probe_key = self.probe_key_li.first().map_or(OwnedDatum::Null, |key| {
            key.eval_in(&probe_row, ctx).unwrap_or(OwnedDatum::Null)
          });
          let key0_ty = self.key_ty_li.first().copied().unwrap_or(SqlType::Unknown);
          if !filter.may_contain(&probe_key, key0_ty) {
            match self.kind {
              JoinKind::Left | JoinKind::Full => out.push(self.join_row(&probe_row, None)),
              JoinKind::Anti | JoinKind::AntiNullAware => out.push(probe_row),
              _ => {}
            }
            continue;
          }
        }
        let mut found = false;
        if let Some(&(mut cursor, _)) = self.bucket_head.get(&hash) {
          while cursor != EMPTY_CHAIN {
            let index = cursor as usize;
            cursor = self.bucket_next.get(index).copied().unwrap_or(EMPTY_CHAIN);
            let Some(build_row) = self.build_row_li.get(index) else {
              continue;
            };
            if !self.keys_equal(&probe_row, build_row)? {
              continue;
            }
            let joined = self.join_row(&probe_row, Some(build_row));
            if let Some(residual) = &self.residual
              && !residual.matches_in(&joined, ctx)?
            {
              continue;
            }
            found = true;
            if let Some(slot) = self.matched.get_mut(index) {
              *slot = true;
            }
            if matches!(
              self.kind,
              JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware
            ) {
              break;
            }
            out.push(joined);
          }
        }
        match self.kind {
          JoinKind::Semi if found => out.push(probe_row),
          JoinKind::Anti | JoinKind::AntiNullAware if !found => out.push(probe_row),
          JoinKind::Left | JoinKind::Full if !found => {
            out.push(self.join_row(&probe_row, None));
          }
          _ => {}
        }
      }
      if !out.is_empty() {
        return Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), out)?));
      }
    }
    if matches!(self.kind, JoinKind::Right | JoinKind::Full) && !self.emitted_unmatched {
      self.emitted_unmatched = true;
      let mut out = Vec::new();
      for (index, row) in self.build_row_li.iter().enumerate() {
        if !self.matched.get(index).copied().unwrap_or(false) {
          let mut joined = vec![OwnedDatum::Null; self.probe_width];
          joined.extend(row.iter().cloned());
          out.push(joined);
        }
      }
      if !out.is_empty() {
        return Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), out)?));
      }
    }
    Ok(None)
  }

  fn join_row(&self, probe_row: &[OwnedDatum], build_row: Option<&DataRow>) -> DataRow {
    let mut out = probe_row.to_vec();
    match build_row {
      Some(row) => out.extend(row.iter().cloned()),
      None => out.extend(repeat_n(OwnedDatum::Null, self.build_width)),
    }
    out
  }

  fn keys_equal(&self, probe_row: &[OwnedDatum], build_row: &[OwnedDatum]) -> Result<bool> {
    for (probe_key, build_key) in self.probe_key_li.iter().zip(&self.build_key_li) {
      let left = probe_key.eval(probe_row)?;
      let right = build_key.eval(build_row)?;
      if left.is_null() || right.is_null() || cmp_datum(&left, &right) != Ordering::Equal {
        return Ok(false);
      }
    }
    Ok(true)
  }
}

impl ExecutorMeta for HashJoinExec {
  fn name(&self) -> &'static str {
    "HashJoin"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

fn push_hash_chain(head: &mut HashMap<u64, (u32, u32)>, next: &mut Vec<u32>, hash: u64, idx: u32) {
  next.push(EMPTY_CHAIN);
  if let Some((_, tail)) = head.get_mut(&hash) {
    if let Some(slot) = next.get_mut(*tail as usize) {
      *slot = idx;
    }
    *tail = idx;
  } else {
    head.insert(hash, (idx, idx));
  }
}

fn key_type_li(key_li: &[ScalarExpr], schema: &[SqlType]) -> Vec<SqlType> {
  key_li
    .iter()
    .map(|key| match key {
      ScalarExpr::Col(col) => schema.get(*col).copied().unwrap_or(SqlType::Unknown),
      _ => SqlType::Unknown,
    })
    .collect()
}

/// Sort-merge join with duplicate-group mark and restore.
pub struct MergeJoinExec {
  out_ty: Vec<SqlType>,
  left: Box<PhysExec>,
  right: Box<PhysExec>,
  left_key_li: Vec<ScalarExpr>,
  right_key_li: Vec<ScalarExpr>,
  kind: JoinKind,
  left_width: usize,
  right_width: usize,
  initialized: bool,
  output_li: Vec<DataRow>,
  cursor: usize,
}

impl MergeJoinExec {
  /// Creates the operator.
  pub fn new(
    left: Box<PhysExec>,
    right: Box<PhysExec>,
    left_key_li: Vec<ScalarExpr>,
    right_key_li: Vec<ScalarExpr>,
    kind: JoinKind,
    out_ty: Vec<SqlType>,
  ) -> Self {
    let left_width = left.schema().len();
    let right_width = right.schema().len();
    Self {
      out_ty,
      left,
      right,
      left_key_li,
      right_key_li,
      kind,
      left_width,
      right_width,
      initialized: false,
      output_li: Vec::new(),
      cursor: 0,
    }
  }

  async fn initialize<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let mut left_row_li = collect_all_async(&mut self.left, ctx).await?;
    let mut right_row_li = collect_all_async(&mut self.right, ctx).await?;
    let right_has_null = right_row_li.iter().any(|row| {
      self
        .right_key_li
        .iter()
        .any(|key| key.eval_in(row, ctx).is_ok_and(|value| value.is_null()))
    });
    if self.kind == JoinKind::AntiNullAware && right_has_null {
      self.output_li = Vec::new();
      self.initialized = true;
      return Ok(());
    }
    sort_by_expr(&mut left_row_li, &self.left_key_li)?;
    sort_by_expr(&mut right_row_li, &self.right_key_li)?;
    let mut out = Vec::new();
    let mut left_hit = vec![false; left_row_li.len()];
    let mut right_hit = vec![false; right_row_li.len()];
    let mut left_index = 0usize;
    let mut right_index = 0usize;
    while left_index < left_row_li.len() && right_index < right_row_li.len() {
      ctx.checkpoint().await?;
      let Some(left_row) = left_row_li.get(left_index) else {
        break;
      };
      let Some(right_row) = right_row_li.get(right_index) else {
        break;
      };
      let order = self.cmp_key(left_row, right_row)?;
      match order {
        Ordering::Less => {
          if matches!(self.kind, JoinKind::Left | JoinKind::Full) {
            out.push(self.left_join(left_row, None));
            if let Some(slot) = left_hit.get_mut(left_index) {
              *slot = true;
            }
          }
          left_index += 1;
        }
        Ordering::Greater => {
          if matches!(self.kind, JoinKind::Right | JoinKind::Full) {
            out.push(self.right_join(None, right_row));
          }
          if let Some(slot) = right_hit.get_mut(right_index) {
            *slot = true;
          }
          right_index += 1;
        }
        Ordering::Equal => {
          if !self.keys_match(left_row, right_row)? {
            // A `NULL` on either side never satisfies an equi-join. Advance
            // both cursors so the null groups terminate without matching.
            left_index += 1;
            right_index += 1;
            continue;
          }
          let left_end = self.group_end(&left_row_li, left_index)?;
          let right_end = self.group_end_right(&right_row_li, right_index)?;
          for li in left_index..left_end {
            for ri in right_index..right_end {
              let Some(left_row) = left_row_li.get(li) else {
                continue;
              };
              let Some(right_row) = right_row_li.get(ri) else {
                continue;
              };
              if let Some(slot) = left_hit.get_mut(li) {
                *slot = true;
              }
              if let Some(slot) = right_hit.get_mut(ri) {
                *slot = true;
              }
              if !matches!(
                self.kind,
                JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware
              ) {
                out.push(self.left_join(left_row, Some(right_row)));
              }
            }
            if self.kind == JoinKind::Semi
              && let Some(left_row) = left_row_li.get(li)
            {
              out.push(self.left_join(left_row, None));
            }
          }
          left_index = left_end;
          right_index = right_end;
        }
      }
    }
    match self.kind {
      JoinKind::Left | JoinKind::Full => {
        for (index, row) in left_row_li.iter().enumerate() {
          if !left_hit.get(index).copied().unwrap_or(false) {
            out.push(self.left_join(row, None));
          }
        }
        if self.kind == JoinKind::Full {
          for (index, row) in right_row_li.iter().enumerate() {
            if !right_hit.get(index).copied().unwrap_or(false) {
              out.push(self.right_join(None, row));
            }
          }
        }
      }
      JoinKind::Anti | JoinKind::AntiNullAware => {
        for (index, row) in left_row_li.iter().enumerate() {
          if !left_hit.get(index).copied().unwrap_or(false) {
            if self.kind == JoinKind::AntiNullAware
              && !right_row_li.is_empty()
              && self
                .left_key_li
                .iter()
                .any(|key| key.eval_in(row, ctx).is_ok_and(|value| value.is_null()))
            {
              continue;
            }
            out.push(self.left_join(row, None));
          }
        }
      }
      JoinKind::Right => {
        for (index, row) in right_row_li.iter().enumerate() {
          if !right_hit.get(index).copied().unwrap_or(false) {
            out.push(self.right_join(None, row));
          }
        }
      }
      _ => {}
    }
    self.output_li = out;
    self.initialized = true;
    Ok(())
  }

  fn cmp_key(&self, left_row: &[OwnedDatum], right_row: &[OwnedDatum]) -> Result<Ordering> {
    for (left_key, right_key) in self.left_key_li.iter().zip(&self.right_key_li) {
      let left = left_key.eval(left_row)?;
      let right = right_key.eval(right_row)?;
      match (left.is_null(), right.is_null()) {
        (true, true) => {}
        (true, false) => return Ok(Ordering::Less),
        (false, true) => return Ok(Ordering::Greater),
        (false, false) => {
          let order = cmp_datum(&left, &right);
          if order != Ordering::Equal {
            return Ok(order);
          }
        }
      }
    }
    Ok(Ordering::Equal)
  }

  /// Whether two rows with equal sort keys may actually join.
  fn keys_match(&self, left_row: &[OwnedDatum], right_row: &[OwnedDatum]) -> Result<bool> {
    for (left_key, right_key) in self.left_key_li.iter().zip(&self.right_key_li) {
      let left = left_key.eval(left_row)?;
      let right = right_key.eval(right_row)?;
      if left.is_null() || right.is_null() || cmp_datum(&left, &right) != Ordering::Equal {
        return Ok(false);
      }
    }
    Ok(true)
  }

  fn group_end(&self, row_li: &[DataRow], start: usize) -> Result<usize> {
    let Some(row) = row_li.get(start) else {
      return Ok(start);
    };
    let mut end = start + 1;
    while let Some(next) = row_li.get(end) {
      if self.cmp_key(row, next)? != Ordering::Equal {
        break;
      }
      end += 1;
    }
    Ok(end)
  }

  fn group_end_right(&self, row_li: &[DataRow], start: usize) -> Result<usize> {
    let Some(row) = row_li.get(start) else {
      return Ok(start);
    };
    let mut end = start + 1;
    while let Some(next) = row_li.get(end) {
      if self.cmp_right_key(row, next)? != Ordering::Equal {
        break;
      }
      end += 1;
    }
    Ok(end)
  }

  fn cmp_right_key(&self, left_row: &[OwnedDatum], right_row: &[OwnedDatum]) -> Result<Ordering> {
    for key in &self.right_key_li {
      let left = key.eval(left_row)?;
      let right = key.eval(right_row)?;
      match (left.is_null(), right.is_null()) {
        (true, true) => {}
        (true, false) => return Ok(Ordering::Less),
        (false, true) => return Ok(Ordering::Greater),
        (false, false) => {
          let order = cmp_datum(&left, &right);
          if order != Ordering::Equal {
            return Ok(order);
          }
        }
      }
    }
    Ok(Ordering::Equal)
  }

  fn left_join(&self, left: &[OwnedDatum], right: Option<&DataRow>) -> DataRow {
    let mut out = left.to_vec();
    match right {
      Some(row) => out.extend(row.iter().cloned()),
      None => out.extend(repeat_n(OwnedDatum::Null, self.right_width)),
    }
    out
  }

  fn right_join(&self, left: Option<&DataRow>, right: &[OwnedDatum]) -> DataRow {
    let mut out = Vec::new();
    match left {
      Some(row) => out.extend(row.iter().cloned()),
      None => out.extend(repeat_n(OwnedDatum::Null, self.left_width)),
    }
    out.extend(right.iter().cloned());
    out
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if !self.initialized {
      self.initialize(ctx).await?;
    }
    ctx.checkpoint().await?;
    if self.cursor >= self.output_li.len() {
      return Ok(None);
    }
    let end = (self.cursor + DEFAULT_CHUNK_ROW_CNT).min(self.output_li.len());
    let mut row_li = Vec::with_capacity(end - self.cursor);
    for row in &self.output_li[self.cursor..end] {
      row_li.push(row.clone());
    }
    self.cursor = end;
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
  }
}

impl ExecutorMeta for MergeJoinExec {
  fn name(&self) -> &'static str {
    "MergeJoin"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Collects every row of an input operator.
pub async fn collect_all_async<D: SqlDialect, P: SysViewHostSpi>(
  input: &mut PhysExec,
  ctx: &mut ExecContext<D, P>,
) -> Result<Vec<DataRow>> {
  let mut out = Vec::new();
  while let Some(chunk) = next_boxed(input, ctx).await? {
    ctx.checkpoint().await?;
    out.extend(chunk.into_row_li());
  }
  Ok(out)
}

fn sort_by_expr(row_li: &mut [DataRow], key_li: &[ScalarExpr]) -> Result<()> {
  let mut decorated: Vec<(Vec<OwnedDatum>, usize)> = Vec::with_capacity(row_li.len());
  for (index, row) in row_li.iter().enumerate() {
    let mut key = Vec::with_capacity(key_li.len());
    for expr in key_li {
      key.push(expr.eval(row)?);
    }
    decorated.push((key, index));
  }
  decorated.sort_by(|left, right| {
    for (left_value, right_value) in left.0.iter().zip(&right.0) {
      match (left_value.is_null(), right_value.is_null()) {
        (true, true) => {}
        (true, false) => return Ordering::Less,
        (false, true) => return Ordering::Greater,
        (false, false) => {
          let order = cmp_datum(left_value, right_value);
          if order != Ordering::Equal {
            return order;
          }
        }
      }
    }
    left.1.cmp(&right.1)
  });
  let original = row_li.to_vec();
  let mut slot_li: Vec<Option<DataRow>> = original.into_iter().map(Some).collect();
  for (position, (_, index)) in decorated.into_iter().enumerate() {
    if let Some(row) = slot_li.get_mut(index).and_then(Option::take)
      && let Some(slot) = row_li.get_mut(position)
    {
      *slot = row;
    }
  }
  Ok(())
}

/// `UNION` / `INTERSECT` / `EXCEPT`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetOpKind {
  /// `UNION`.
  Union,
  /// `INTERSECT`.
  Intersect,
  /// `EXCEPT`.
  Except,
}

/// Set operation over two inputs with exact duplicate handling.
pub struct SetOpExec {
  out_ty: Vec<SqlType>,
  left: Box<PhysExec>,
  right: Box<PhysExec>,
  kind: SetOpKind,
  all: bool,
  initialized: bool,
  output_li: Vec<DataRow>,
  cursor: usize,
}

impl SetOpExec {
  /// Creates the operator.
  pub fn new(
    left: Box<PhysExec>,
    right: Box<PhysExec>,
    kind: SetOpKind,
    all: bool,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self {
      out_ty,
      left,
      right,
      kind,
      all,
      initialized: false,
      output_li: Vec::new(),
      cursor: 0,
    }
  }

  async fn initialize<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let left_row_li = collect_all_async(&mut self.left, ctx).await?;
    let right_row_li = collect_all_async(&mut self.right, ctx).await?;
    let width = self.out_ty.len();
    let key_li: Vec<usize> = (0..width).collect();
    let mut seen: HashSet<Vec<u8>> = HashSet::default();
    let mut out = Vec::new();
    match self.kind {
      SetOpKind::Union => {
        for row in left_row_li.into_iter().chain(right_row_li) {
          let key = row_key(&row, &key_li)?;
          if self.all || seen.insert(key) {
            out.push(row);
          }
        }
      }
      SetOpKind::Intersect => {
        let mut right_cnt: HashMap<Vec<u8>, usize> = HashMap::default();
        for row in &right_row_li {
          *right_cnt.entry(row_key(row, &key_li)?).or_insert(0) += 1;
        }
        for row in left_row_li {
          let key = row_key(&row, &key_li)?;
          if self.all {
            if let Some(cnt) = right_cnt.get_mut(&key)
              && *cnt > 0
            {
              *cnt -= 1;
              out.push(row);
            }
          } else if right_cnt.contains_key(&key) && seen.insert(key) {
            out.push(row);
          }
        }
      }
      SetOpKind::Except => {
        let mut right_cnt: HashMap<Vec<u8>, usize> = HashMap::default();
        for row in &right_row_li {
          *right_cnt.entry(row_key(row, &key_li)?).or_insert(0) += 1;
        }
        for row in left_row_li {
          let key = row_key(&row, &key_li)?;
          if self.all {
            if let Some(cnt) = right_cnt.get_mut(&key)
              && *cnt > 0
            {
              *cnt -= 1;
              continue;
            }
            out.push(row);
          } else if !right_cnt.contains_key(&key) && seen.insert(key) {
            out.push(row);
          }
        }
      }
    }
    self.output_li = out;
    self.initialized = true;
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if !self.initialized {
      self.initialize(ctx).await?;
    }
    ctx.checkpoint().await?;
    if self.cursor >= self.output_li.len() {
      return Ok(None);
    }
    let end = (self.cursor + DEFAULT_CHUNK_ROW_CNT).min(self.output_li.len());
    let mut row_li = Vec::with_capacity(end - self.cursor);
    for row in &self.output_li[self.cursor..end] {
      row_li.push(row.clone());
    }
    self.cursor = end;
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
  }
}

impl ExecutorMeta for SetOpExec {
  fn name(&self) -> &'static str {
    "SetOp"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// One pre-bound subquery executed before the enclosing plan emits rows.
pub struct SubqueryPlan {
  /// Evaluation kind.
  pub kind: SubqueryKind,
  /// Left operand of an `IN` test.
  pub left: Option<ScalarExpr>,
  /// Element type collected by an `ARRAY(SELECT ...)` subquery.
  pub elem_ty: SqlType,
  /// Subquery plan.
  pub child: Box<PhysExec>,
  /// Index into [`SlotValue::subquery_li`], the plan identifier.
  pub index: usize,
}

/// Publishes scalar subquery results into the cell shared by every bound
/// expression, then streams the wrapped plan unchanged.
pub struct SubqueryExec {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec>,
  plan_li: Vec<SubqueryPlan>,
  subquery: SubqueryCell,
  initialized: bool,
}

impl SubqueryExec {
  /// Creates the operator.
  pub fn new(
    input: Box<PhysExec>,
    plan_li: Vec<SubqueryPlan>,
    subquery: SubqueryCell,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self {
      out_ty,
      input,
      plan_li,
      subquery,
      initialized: false,
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if !self.initialized {
      self.initialized = true;
      let mut subquery_li: Vec<OwnedDatum> = Vec::new();
      // Scalar and EXISTS results are published before any `IN` comparison so
      // `(SELECT expr) IN (SELECT ...)` sees the already-evaluated left value.
      for in_pass in [false, true] {
        for plan in &mut self.plan_li {
          if (plan.kind == SubqueryKind::In) != in_pass {
            continue;
          }
          ctx.checkpoint().await?;
          let row_li = Box::pin(collect_all_async(&mut plan.child, ctx)).await?;
          let value = match plan.kind {
            SubqueryKind::Scalar => {
              if row_li.len() > 1 {
                return Err(Error::CardinalityViolation(
                  "more than one row returned by a subquery used as an expression",
                ));
              }
              row_li
                .first()
                .and_then(|row| row.first())
                .cloned()
                .unwrap_or(OwnedDatum::Null)
            }
            SubqueryKind::Exists => OwnedDatum::Bool(!row_li.is_empty()),
            SubqueryKind::In => match &plan.left {
              // A correlated `IN` operand depends on the outer row, which this
              // pre-pass cannot see; it stays `NULL` instead of guessing.
              Some(left) => match left.eval_in(&[], ctx) {
                Ok(left_value) => in_value(&left_value, &row_li),
                Err(_) => OwnedDatum::Null,
              },
              None => OwnedDatum::Null,
            },
            SubqueryKind::Array => array_value(plan.elem_ty, &row_li)?,
          };
          if subquery_li.len() <= plan.index {
            subquery_li.resize(plan.index.saturating_add(1), OwnedDatum::Null);
          }
          if let Some(slot) = subquery_li.get_mut(plan.index) {
            *slot = value;
          }
          let mut shared = self.subquery.borrow_mut();
          if shared.len() < subquery_li.len() {
            shared.resize(subquery_li.len(), OwnedDatum::Null);
          }
          shared.clone_from(&subquery_li);
        }
      }
      *self.subquery.borrow_mut() = subquery_li;
    }
    Box::pin(self.input.next_chunk(ctx)).await
  }
}

impl ExecutorMeta for SubqueryExec {
  fn name(&self) -> &'static str {
    "Subquery"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Rebuilds one correlated subquery plan for a single outer row.
pub type SubqueryFactory = Box<dyn FnMut() -> Result<Box<PhysExec>>>;

/// Outer-row key extractor used by hash-decorrelated correlated subqueries.
pub enum OuterKeyExpr {
  /// Direct read of enclosing row column `col_slot`.
  Col(usize),
  /// General expression evaluated while `outer` holds the enclosing row.
  Expr(ScalarExpr),
}

impl OuterKeyExpr {
  #[inline]
  const fn uses_outer_cell(&self) -> bool {
    matches!(self, Self::Expr(_))
  }
}

/// Single-pass hash set state for a decorrelated `EXISTS` subquery.
pub struct DecorrelatedExists {
  /// Uncorrelated inner pipeline built once with local filters pushed down.
  pub inner: Option<Box<PhysExec>>,
  /// Inner correlation key expressions.
  pub inner_key_li: Vec<ScalarExpr>,
  /// Outer correlation key extractors aligned with `inner_key_li`.
  pub outer_key_li: Vec<OuterKeyExpr>,
  /// Populated on the first outer batch from `inner`.
  pub set: Option<HashSet<Vec<u8>>>,
}

/// Single-pass hash-grouped aggregate state for a decorrelated scalar subquery.
pub struct DecorrelatedScalarAgg {
  /// Uncorrelated inner pipeline built once with local filters pushed down.
  pub inner: Option<Box<PhysExec>>,
  /// Inner correlation key expressions.
  pub inner_key_li: Vec<ScalarExpr>,
  /// Outer correlation key extractors aligned with `inner_key_li`.
  pub outer_key_li: Vec<OuterKeyExpr>,
  /// Ungrouped aggregate specifications inside the subquery.
  pub agg_li: Vec<AggSpec>,
  /// Declared output types of `agg_li`.
  pub agg_out_ty: Vec<SqlType>,
  /// Optional scalar projection applied to finalized aggregate columns.
  pub top_project: Option<ScalarExpr>,
  /// Cached scalar results keyed by encoded non-null correlation tuple.
  pub result_map: Option<HashMap<Vec<u8>, OwnedDatum>>,
  /// Result when no inner row matches or any outer key is `NULL`.
  pub empty_value: OwnedDatum,
}

/// Execution strategy for one correlated subquery.
pub enum CorrelatedExecMode {
  /// Rebuilds and runs the subquery pipeline for every outer row.
  PerRow(SubqueryFactory),
  /// Evaluates a correlated `EXISTS` subquery in a single pass over the inner table.
  HashExists(DecorrelatedExists),
  /// Evaluates a correlated scalar aggregate subquery in a single hash-grouped pass.
  HashScalarAgg(Box<DecorrelatedScalarAgg>),
}

/// One correlated subquery attached to an outer operator.
pub struct CorrelatedSubqueryPlan {
  /// Evaluation kind.
  pub kind: SubqueryKind,
  /// Left operand of an `IN` test.
  pub left: Option<ScalarExpr>,
  /// Element type collected by an `ARRAY(SELECT ...)` subquery.
  pub elem_ty: SqlType,
  /// Execution strategy (`PerRow` or single-pass hash decorrelation).
  pub mode: CorrelatedExecMode,
  /// Index into [`SlotValue::subquery_li`].
  pub index: usize,
}

impl CorrelatedSubqueryPlan {
  #[inline]
  fn uses_outer_cell(&self) -> bool {
    match &self.mode {
      CorrelatedExecMode::PerRow(_) => true,
      CorrelatedExecMode::HashExists(exists) => exists
        .outer_key_li
        .iter()
        .any(OuterKeyExpr::uses_outer_cell),
      CorrelatedExecMode::HashScalarAgg(agg) => {
        agg.outer_key_li.iter().any(OuterKeyExpr::uses_outer_cell)
      }
    }
  }
}

/// Action performed per outer row once correlated subquery slots are populated.
pub enum CorrelatedMode {
  /// Retain rows matching the predicate.
  Filter(Box<Predicate>),
  /// Project each outer row into a new tuple.
  Project(Vec<ScalarExpr>),
}

/// Evaluates correlated scalar, `EXISTS`, and `IN` subqueries per outer row or in one pass.
pub struct CorrelatedSubqueryExec {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec>,
  mode: CorrelatedMode,
  plan_li: Vec<CorrelatedSubqueryPlan>,
  outer: OuterRowCell,
  parent_outer: Option<OuterRowCell>,
  subquery: SubqueryCell,
  key_buf: Vec<u8>,
}

/// Configuration for building [`CorrelatedSubqueryExec`].
pub struct CorrelatedSubquerySpec {
  /// Output column types.
  pub out_ty: Vec<SqlType>,
  /// Upstream input operator.
  pub input: Box<PhysExec>,
  /// Filter or projection evaluated per row.
  pub mode: CorrelatedMode,
  /// Correlated subqueries evaluated before `mode`.
  pub plan_li: Vec<CorrelatedSubqueryPlan>,
  /// Enclosing-row stack cell read by inner [`Slot::OuterRef`] slots.
  pub outer: OuterRowCell,
  /// Enclosing-scope outer stack, if nested inside another correlated operator.
  pub parent_outer: Option<OuterRowCell>,
  /// Shared cell populated for [`Slot::Subquery`] slots.
  pub subquery: SubqueryCell,
}

fn encode_inner_key_into(
  key_li: &[ScalarExpr],
  row: &[OwnedDatum],
  out: &mut Vec<u8>,
) -> Result<bool> {
  out.clear();
  for key in key_li {
    let value = key.eval(row)?;
    if value.is_null() {
      return Ok(false);
    }
    append_canonical_key(&value, out);
  }
  Ok(true)
}

fn encode_outer_key_into(
  key_li: &[OuterKeyExpr],
  row: &[OwnedDatum],
  out: &mut Vec<u8>,
) -> Result<bool> {
  out.clear();
  for key in key_li {
    match key {
      OuterKeyExpr::Col(idx) => {
        let value = row.get(*idx).unwrap_or(&OwnedDatum::Null);
        if value.is_null() {
          return Ok(false);
        }
        append_canonical_key(value, out);
      }
      OuterKeyExpr::Expr(expr) => {
        let value = expr.eval(row)?;
        if value.is_null() {
          return Ok(false);
        }
        append_canonical_key(&value, out);
      }
    }
  }
  Ok(true)
}

async fn init_decorrelated_exists<D: SqlDialect, P: SysViewHostSpi>(
  exists: &mut DecorrelatedExists,
  ctx: &mut ExecContext<D, P>,
) -> Result<()> {
  if exists.set.is_some() {
    return Ok(());
  }
  let mut set = HashSet::default();
  let mut key_buf = Vec::new();
  if let Some(mut inner) = exists.inner.take() {
    while let Some(chunk) = next_boxed(&mut inner, ctx).await? {
      ctx.checkpoint().await?;
      for row in chunk.row_slice() {
        if encode_inner_key_into(&exists.inner_key_li, row, &mut key_buf)?
          && !set.contains(&key_buf)
        {
          set.insert(key_buf.clone());
        }
      }
    }
  }
  exists.set = Some(set);
  Ok(())
}

fn eval_agg_scalar(agg_row: &[OwnedDatum], top_project: Option<&ScalarExpr>) -> Result<OwnedDatum> {
  match top_project {
    Some(expr) => expr.eval(agg_row),
    None => Ok(agg_row.first().cloned().unwrap_or(OwnedDatum::Null)),
  }
}

async fn init_decorrelated_scalar_agg<D: SqlDialect, P: SysViewHostSpi>(
  agg: &mut DecorrelatedScalarAgg,
  ctx: &mut ExecContext<D, P>,
) -> Result<()> {
  if agg.result_map.is_some() {
    return Ok(());
  }
  let empty_state = new_group_state(&agg.agg_li);
  let mut agg_row = Vec::with_capacity(agg.agg_li.len());
  finalize_group_agg(&agg.agg_li, &agg.agg_out_ty, &empty_state, &mut agg_row)?;
  agg.empty_value = eval_agg_scalar(&agg_row, agg.top_project.as_ref())?;

  let mut state_map: HashMap<Vec<u8>, GroupState> = HashMap::default();
  let mut key_buf = Vec::new();
  let mut distinct_key_buf = SmallVec::<[u8; 32]>::new();
  if let Some(mut inner) = agg.inner.take() {
    while let Some(chunk) = next_boxed(&mut inner, ctx).await? {
      ctx.checkpoint().await?;
      for row in chunk.row_slice() {
        if !encode_inner_key_into(&agg.inner_key_li, row, &mut key_buf)? {
          continue;
        }
        if let Some(state) = state_map.get_mut(key_buf.as_slice()) {
          feed_group_row(&agg.agg_li, row, state, &mut distinct_key_buf)?;
        } else {
          let mut state = new_group_state(&agg.agg_li);
          feed_group_row(&agg.agg_li, row, &mut state, &mut distinct_key_buf)?;
          state_map.insert(key_buf.clone(), state);
        }
      }
    }
  }
  let mut out_map = HashMap::with_capacity(state_map.len());
  for (key, state) in state_map {
    agg_row.clear();
    finalize_group_agg(&agg.agg_li, &agg.agg_out_ty, &state, &mut agg_row)?;
    let value = eval_agg_scalar(&agg_row, agg.top_project.as_ref())?;
    out_map.insert(key, value);
  }
  agg.result_map = Some(out_map);
  Ok(())
}

impl CorrelatedSubqueryExec {
  /// Creates the operator.
  pub fn new(spec: CorrelatedSubquerySpec) -> Self {
    Self {
      out_ty: spec.out_ty,
      input: spec.input,
      mode: spec.mode,
      plan_li: spec.plan_li,
      outer: spec.outer,
      parent_outer: spec.parent_outer,
      subquery: spec.subquery,
      key_buf: Vec::new(),
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    let need_outer = self
      .plan_li
      .iter()
      .any(CorrelatedSubqueryPlan::uses_outer_cell);
    while let Some(chunk) = self.input.next_chunk(ctx).await? {
      let row_li = chunk.into_row_li();
      let mut out_li = Vec::with_capacity(row_li.len());
      for row in row_li {
        if need_outer {
          let parent_len = self.parent_outer.as_ref().map_or(0, |p| p.borrow().len());
          let mut stack = Vec::with_capacity(1 + parent_len);
          stack.push(row.clone());
          if let Some(parent) = &self.parent_outer {
            stack.extend(parent.borrow().iter().cloned());
          }
          *self.outer.borrow_mut() = stack;
        }
        for plan in &mut self.plan_li {
          ctx.checkpoint().await?;
          let value = match &mut plan.mode {
            CorrelatedExecMode::PerRow(factory) => {
              let mut child = (factory)()?;
              let row_li = Box::pin(collect_all_async(&mut child, ctx)).await?;
              match plan.kind {
                SubqueryKind::Scalar => {
                  if row_li.len() > 1 {
                    return Err(Error::CardinalityViolation(
                      "more than one row returned by a subquery used as an expression",
                    ));
                  }
                  row_li
                    .first()
                    .and_then(|r| r.first())
                    .cloned()
                    .unwrap_or(OwnedDatum::Null)
                }
                SubqueryKind::Exists => OwnedDatum::Bool(!row_li.is_empty()),
                SubqueryKind::In => match &plan.left {
                  Some(left) => {
                    let left_value = left.eval_in(&row, ctx)?;
                    in_value(&left_value, &row_li)
                  }
                  None => OwnedDatum::Null,
                },
                SubqueryKind::Array => array_value(plan.elem_ty, &row_li)?,
              }
            }
            CorrelatedExecMode::HashExists(exists) => {
              Box::pin(init_decorrelated_exists(exists, ctx)).await?;
              let hit = if encode_outer_key_into(&exists.outer_key_li, &row, &mut self.key_buf)? {
                exists
                  .set
                  .as_ref()
                  .is_some_and(|set| set.contains(self.key_buf.as_slice()))
              } else {
                false
              };
              OwnedDatum::Bool(hit)
            }
            CorrelatedExecMode::HashScalarAgg(agg) => {
              Box::pin(init_decorrelated_scalar_agg(agg, ctx)).await?;
              if encode_outer_key_into(&agg.outer_key_li, &row, &mut self.key_buf)? {
                agg
                  .result_map
                  .as_ref()
                  .and_then(|map| map.get(self.key_buf.as_slice()))
                  .cloned()
                  .unwrap_or_else(|| agg.empty_value.clone())
              } else {
                agg.empty_value.clone()
              }
            }
          };
          let mut guard = self.subquery.borrow_mut();
          if guard.len() <= plan.index {
            guard.resize(plan.index.saturating_add(1), OwnedDatum::Null);
          }
          if let Some(slot) = guard.get_mut(plan.index) {
            *slot = value;
          }
        }
        match &self.mode {
          CorrelatedMode::Filter(pred) => {
            if eval_row_async(ctx, |ctx| pred.matches_in(&row, ctx)).await? {
              out_li.push(row);
            }
          }
          CorrelatedMode::Project(expr_li) => {
            let mut proj = Vec::with_capacity(expr_li.len());
            for expr in expr_li {
              proj.push(eval_row_async(ctx, |ctx| expr.eval_in(&row, ctx)).await?);
            }
            out_li.push(proj);
          }
        }
      }
      if !out_li.is_empty() {
        return Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), out_li)?));
      }
    }
    Ok(None)
  }
}

impl ExecutorMeta for CorrelatedSubqueryExec {
  fn name(&self) -> &'static str {
    "CorrelatedSubquery"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

impl ExecutorMeta for Box<CorrelatedSubqueryExec> {
  fn name(&self) -> &'static str {
    (**self).name()
  }
  fn out_ty(&self) -> &[SqlType] {
    (**self).out_ty()
  }
}

/// Evaluates `left [NOT] IN (subquery rows)` under three-valued logic.
fn in_value(left: &OwnedDatum, row_li: &[DataRow]) -> OwnedDatum {
  if left.is_null() {
    return OwnedDatum::Null;
  }
  let mut saw_null = false;
  for row in row_li {
    let Some(candidate) = row.first() else {
      continue;
    };
    if candidate.is_null() {
      saw_null = true;
      continue;
    }
    if cmp_datum(left, candidate) == Ordering::Equal {
      return OwnedDatum::Bool(true);
    }
  }
  if saw_null {
    OwnedDatum::Null
  } else {
    OwnedDatum::Bool(false)
  }
}

/// Collects the first column of every subquery row into one array.
fn array_value(elem_ty: SqlType, row_li: &[DataRow]) -> Result<OwnedDatum> {
  let item_li: Vec<OwnedDatum> = row_li
    .iter()
    .map(|row| row.first().cloned().unwrap_or(OwnedDatum::Null))
    .collect();
  Ok(OwnedDatum::Array(PgArray::from_owned_slice(
    elem_ty, &item_li,
  )?))
}

/// Rebuilds one correlated subplan for a single outer row.
pub type LateralFactory = Box<dyn FnMut() -> Result<(Box<PhysExec>, Option<Predicate>)>>;

/// Rebuilds one recursive step over the current work table.
pub type RecursiveFactory = Box<dyn FnMut() -> Result<Box<PhysExec>>>;

/// Depth guard of a recursive CTE.
const RECURSIVE_MAX_DEPTH: u32 = 1_000;

/// Nested-loop join whose right input is rebuilt per left row.
pub struct LateralJoinExec {
  out_ty: Vec<SqlType>,
  left: Box<PhysExec>,
  factory: LateralFactory,
  outer: OuterRowCell,
  kind: JoinKind,
  right_width: usize,
  output_li: Vec<DataRow>,
  cursor: usize,
  initialized: bool,
}

impl LateralJoinExec {
  /// Creates the operator.
  pub fn new(
    left: Box<PhysExec>,
    factory: LateralFactory,
    outer: OuterRowCell,
    kind: JoinKind,
    out_ty: Vec<SqlType>,
    right_width: usize,
  ) -> Self {
    Self {
      out_ty,
      left,
      factory,
      outer,
      kind,
      right_width,
      output_li: Vec::new(),
      cursor: 0,
      initialized: false,
    }
  }

  async fn initialize<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let left_li = Box::pin(collect_all_async(&mut self.left, ctx)).await?;
    for left_row in left_li {
      ctx.checkpoint().await?;
      *self.outer.borrow_mut() = vec![left_row.clone()];
      let (mut right, pred) = (self.factory)()?;
      let right_li = Box::pin(collect_all_async(&mut right, ctx)).await?;
      let mut found = false;
      for right_row in right_li {
        let mut combined = left_row.clone();
        combined.extend(right_row);
        if let Some(pred) = &pred
          && !pred.matches_in(&combined, ctx)?
        {
          continue;
        }
        found = true;
        if matches!(
          self.kind,
          JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware
        ) {
          break;
        }
        self.output_li.push(combined);
      }
      match self.kind {
        JoinKind::Semi if found => self.output_li.push(left_row),
        JoinKind::Anti | JoinKind::AntiNullAware if !found => self.output_li.push(left_row),
        JoinKind::Left if !found => {
          let mut row = left_row;
          row.extend(repeat_n(OwnedDatum::Null, self.right_width));
          self.output_li.push(row);
        }
        _ => {}
      }
    }
    self.initialized = true;
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if !self.initialized {
      self.initialize(ctx).await?;
    }
    if self.cursor >= self.output_li.len() {
      return Ok(None);
    }
    let end = (self.cursor + DEFAULT_CHUNK_ROW_CNT).min(self.output_li.len());
    let row_li = self.output_li[self.cursor..end].to_vec();
    self.cursor = end;
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
  }
}

impl ExecutorMeta for LateralJoinExec {
  fn name(&self) -> &'static str {
    "LateralJoin"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Recursive CTE iteration over a rebuilt step plan.
pub struct RecursiveCteExec {
  out_ty: Vec<SqlType>,
  seed: Box<PhysExec>,
  factory: RecursiveFactory,
  union_all: bool,
  delta: Rc<RefCell<Vec<DataRow>>>,
  output_li: Vec<DataRow>,
  cursor: usize,
  initialized: bool,
}

impl RecursiveCteExec {
  /// Creates the operator.
  pub fn new(
    seed: Box<PhysExec>,
    factory: RecursiveFactory,
    union_all: bool,
    out_ty: Vec<SqlType>,
    delta: Rc<RefCell<Vec<DataRow>>>,
  ) -> Self {
    Self {
      out_ty,
      seed,
      factory,
      union_all,
      delta,
      output_li: Vec::new(),
      cursor: 0,
      initialized: false,
    }
  }

  async fn initialize<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let key_li: Vec<usize> = (0..self.out_ty.len()).collect();
    let mut seen: HashSet<Vec<u8>> = HashSet::default();
    let mut output = Vec::new();
    let mut delta = Vec::new();
    for row in Box::pin(collect_all_async(&mut self.seed, ctx)).await? {
      if self.union_all || seen.insert(row_key(&row, &key_li)?) {
        output.push(row.clone());
        delta.push(row);
      }
    }
    let mut depth = 0_u32;
    while !delta.is_empty() {
      if depth >= RECURSIVE_MAX_DEPTH {
        return Err(Error::Invalid("recursive CTE exceeded its depth guard"));
      }
      *self.delta.borrow_mut() = take(&mut delta);
      let mut step = (self.factory)()?;
      let next = Box::pin(collect_all_async(&mut step, ctx)).await?;
      let mut fresh: Vec<DataRow> = Vec::new();
      for row in next {
        if self.union_all || seen.insert(row_key(&row, &key_li)?) {
          fresh.push(row);
        }
      }
      output.extend(fresh.iter().cloned());
      delta = fresh;
      depth = depth.saturating_add(1);
    }
    self.output_li = output;
    self.initialized = true;
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if !self.initialized {
      self.initialize(ctx).await?;
    }
    if self.cursor >= self.output_li.len() {
      return Ok(None);
    }
    let end = (self.cursor + DEFAULT_CHUNK_ROW_CNT).min(self.output_li.len());
    let row_li = self.output_li[self.cursor..end].to_vec();
    self.cursor = end;
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
  }
}

impl ExecutorMeta for RecursiveCteExec {
  fn name(&self) -> &'static str {
    "RecursiveCte"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// One work-table snapshot consumed by a rebuilt recursive step.
pub struct DeltaExec {
  out_ty: Vec<SqlType>,
  delta: Rc<RefCell<Vec<DataRow>>>,
  emitted: bool,
}

impl DeltaExec {
  /// Creates the operator.
  pub fn new(delta: Rc<RefCell<Vec<DataRow>>>, out_ty: Vec<SqlType>) -> Self {
    Self {
      out_ty,
      delta,
      emitted: false,
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    ctx.checkpoint().await?;
    if self.emitted {
      return Ok(None);
    }
    self.emitted = true;
    let row_li = self.delta.borrow().clone();
    if row_li.is_empty() {
      return Ok(None);
    }
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
  }
}

impl ExecutorMeta for DeltaExec {
  fn name(&self) -> &'static str {
    "Delta"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// One recursive step over the delta produced by the previous iteration.
pub type RecursiveStep = Box<dyn FnMut(&[DataRow]) -> Result<Vec<DataRow>>>;

/// Recursive CTE work-table iteration.
pub struct RecursiveExec {
  out_ty: Vec<SqlType>,
  seed: Box<PhysExec>,
  step: Rc<RefCell<RecursiveStep>>,
  union_all: bool,
  max_depth: u32,
  initialized: bool,
  output_li: Vec<DataRow>,
  cursor: usize,
}

impl RecursiveExec {
  /// Creates the operator.
  pub fn new(
    seed: Box<PhysExec>,
    step: RecursiveStep,
    union_all: bool,
    max_depth: u32,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self {
      out_ty,
      seed,
      step: Rc::new(RefCell::new(step)),
      union_all,
      max_depth,
      initialized: false,
      output_li: Vec::new(),
      cursor: 0,
    }
  }

  async fn initialize<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let key_li: Vec<usize> = (0..self.out_ty.len()).collect();
    let mut seen: HashSet<Vec<u8>> = HashSet::default();
    let mut output = Vec::new();
    let seed_row_li = collect_all_async(&mut self.seed, ctx).await?;
    let mut delta = Vec::with_capacity(seed_row_li.len());
    for row in seed_row_li {
      if self.union_all {
        delta.push(row.clone());
        output.push(row);
      } else {
        let key = row_key(&row, &key_li)?;
        if seen.insert(key) {
          output.push(row.clone());
          delta.push(row);
        }
      }
    }
    let mut depth = 0u32;
    while !delta.is_empty() {
      ctx.checkpoint().await?;
      if depth >= self.max_depth {
        return Err(Error::Invalid("recursive CTE exceeded its depth guard"));
      }
      let next = {
        let mut step = self.step.borrow_mut();
        step(&delta)?
      };
      let mut fresh: Vec<DataRow> = Vec::new();
      for row in next {
        if self.union_all {
          fresh.push(row);
        } else {
          let key = row_key(&row, &key_li)?;
          if seen.insert(key) {
            fresh.push(row);
          }
        }
      }
      output.extend(fresh.iter().cloned());
      delta = fresh;
      depth += 1;
    }
    self.output_li = output;
    self.initialized = true;
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if !self.initialized {
      self.initialize(ctx).await?;
    }
    ctx.checkpoint().await?;
    if self.cursor >= self.output_li.len() {
      return Ok(None);
    }
    let end = (self.cursor + DEFAULT_CHUNK_ROW_CNT).min(self.output_li.len());
    let mut row_li = Vec::with_capacity(end - self.cursor);
    for row in &self.output_li[self.cursor..end] {
      row_li.push(row.clone());
    }
    self.cursor = end;
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
  }
}

impl ExecutorMeta for RecursiveExec {
  fn name(&self) -> &'static str {
    "Recursive"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Source of one primary-key column value fed into [`PkLookupJoinExec`].
#[derive(Debug, Clone)]
pub enum PkKeySource {
  /// Read the key value from slot `usize` of the outer row.
  OuterCol(usize),
  /// Fixed constant or bound parameter value.
  Const(OwnedDatum),
}

/// Batched primary-key lookup join (`batch_get` in 256-row batches) over an inner [`TableStore`].
pub struct PkLookupJoinExec {
  outer: Box<PhysExec>,
  store: Box<TableStore>,
  txn: Rc<Mutex<SqlTxn>>,
  projection: Vec<ColId>,
  pk_source_li: Vec<PkKeySource>,
  inner_scan_residual: Option<Predicate>,
  inner_right_residual: Option<Predicate>,
  join_residual: Option<Predicate>,
  swap_output: bool,
  out_ty: Vec<SqlType>,
  batch_size: usize,
  outer_buf: VecDeque<DataRow>,
  outer_done: bool,
}

/// Static configuration for constructing [`PkLookupJoinExec`].
pub struct PkLookupJoinCfg {
  /// Projected columns of the inner table.
  pub projection: Vec<ColId>,
  /// Primary-key component sources ordered identically to `pk_col_li(store.meta())`.
  pub pk_source_li: Vec<PkKeySource>,
  /// Original scan-level residual predicate on inner rows.
  pub inner_scan_residual: Option<Predicate>,
  /// Pushed-down single-side predicate on inner rows.
  pub inner_right_residual: Option<Predicate>,
  /// Join predicate evaluated against assembled `(left || right)` rows.
  pub join_residual: Option<Predicate>,
  /// When `true`, inner columns precede outer columns in output rows (`left` was inner).
  pub swap_output: bool,
  /// Combined output column types.
  pub out_ty: Vec<SqlType>,
}

impl PkLookupJoinExec {
  /// Creates a batched PK lookup join operator with the default 256-row batch size.
  pub fn new(
    outer: Box<PhysExec>,
    store: TableStore,
    txn: Rc<Mutex<SqlTxn>>,
    cfg: PkLookupJoinCfg,
  ) -> Self {
    Self {
      outer,
      store: Box::new(store),
      txn,
      projection: cfg.projection,
      pk_source_li: cfg.pk_source_li,
      inner_scan_residual: cfg.inner_scan_residual,
      inner_right_residual: cfg.inner_right_residual,
      join_residual: cfg.join_residual,
      swap_output: cfg.swap_output,
      out_ty: cfg.out_ty,
      batch_size: 256,
      outer_buf: VecDeque::new(),
      outer_done: false,
    }
  }

  async fn fill_outer_batch<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Vec<DataRow>> {
    let target = self.batch_size.max(1);
    while self.outer_buf.len() < target && !self.outer_done {
      match next_boxed(&mut self.outer, ctx).await? {
        Some(chunk) => self.outer_buf.extend(chunk.into_row_li()),
        None => self.outer_done = true,
      }
    }
    let take_cnt = self.outer_buf.len().min(target);
    Ok(self.outer_buf.drain(..take_cnt).collect())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    loop {
      ctx.checkpoint().await?;
      let outer_batch = self.fill_outer_batch(ctx).await?;
      if outer_batch.is_empty() {
        return Ok(None);
      }
      let meta = self.store.meta();
      let phys_table_id = meta.phys_table_id;
      let scope_id = meta.scope_id;
      let mut unique_handle_li: Vec<Handle> = Vec::with_capacity(outer_batch.len());
      let mut row_slot_li: Vec<Option<usize>> = Vec::with_capacity(outer_batch.len());
      {
        let mut handle_map: HashMap<Vec<u8>, usize> = HashMap::with_capacity(outer_batch.len());
        let mut key_vals: SmallVec<[&OwnedDatum; 8]> =
          SmallVec::with_capacity(self.pk_source_li.len());
        for outer_row in &outer_batch {
          key_vals.clear();
          let mut valid = true;
          for src in &self.pk_source_li {
            let val = match src {
              PkKeySource::OuterCol(col) => match outer_row.get(*col) {
                Some(v) => v,
                None => {
                  valid = false;
                  break;
                }
              },
              PkKeySource::Const(v) => v,
            };
            if val.is_null() {
              valid = false;
              break;
            }
            key_vals.push(val);
          }
          let handle_idx = if valid && let Some(handle) = encode_pk_handle_ordered(meta, &key_vals)
          {
            let enc = handle.encode_handle();
            if let Some(&idx) = handle_map.get(&enc) {
              Some(idx)
            } else {
              let idx = unique_handle_li.len();
              unique_handle_li.push(handle);
              handle_map.insert(enc, idx);
              Some(idx)
            }
          } else {
            None
          };
          row_slot_li.push(handle_idx);
        }
      }
      if unique_handle_li.is_empty() {
        continue;
      }
      let fetched_li = {
        let mut txn = ctx.race(self.txn.lock()).await?;
        if txn.isolation().is_serializable() {
          ctx
            .race(txn.track_epoch(phys_table_id, scope_id))
            .await?
            .map_err(Error::Store)?;
        }
        ctx
          .race(
            self
              .store
              .batch_get_projected_rows(&mut txn, &unique_handle_li, &self.projection),
          )
          .await?
          .map_err(Error::Store)?
      };
      let mut resolved_li: Vec<Option<DataRow>> = Vec::with_capacity(fetched_li.len());
      for row_opt in fetched_li {
        let Some(inner_row) = row_opt else {
          resolved_li.push(None);
          continue;
        };
        if let Some(pred) = &self.inner_scan_residual
          && !pred.matches_in(&inner_row, ctx)?
        {
          resolved_li.push(None);
          continue;
        }
        if let Some(pred) = &self.inner_right_residual
          && !pred.matches_in(&inner_row, ctx)?
        {
          resolved_li.push(None);
          continue;
        }
        resolved_li.push(Some(inner_row));
      }
      let mut out_rows = Vec::with_capacity(outer_batch.len());
      for (outer_row, slot_opt) in outer_batch.into_iter().zip(row_slot_li) {
        let Some(slot_idx) = slot_opt else {
          continue;
        };
        let Some(inner_row) = resolved_li.get(slot_idx).and_then(Option::as_ref) else {
          continue;
        };
        let mut combined = Vec::with_capacity(outer_row.len() + inner_row.len());
        if self.swap_output {
          combined.extend(inner_row.iter().cloned());
          combined.extend(outer_row);
        } else {
          combined.extend(outer_row);
          combined.extend(inner_row.iter().cloned());
        }
        if let Some(pred) = &self.join_residual
          && !pred.matches_in(&combined, ctx)?
        {
          continue;
        }
        out_rows.push(combined);
      }
      if !out_rows.is_empty() {
        return Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), out_rows)?));
      }
    }
  }
}

impl ExecutorMeta for PkLookupJoinExec {
  fn name(&self) -> &'static str {
    "PkLookupJoin"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

impl ExecutorMeta for Box<PkLookupJoinExec> {
  fn name(&self) -> &'static str {
    (**self).name()
  }
  fn out_ty(&self) -> &[SqlType] {
    (**self).out_ty()
  }
}
