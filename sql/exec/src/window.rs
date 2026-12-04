//! PostgreSQL 19 window evaluation with `ROWS`, `RANGE` and `GROUPS` frames.

use core::{cmp::Ordering, mem::take};
use std::collections::VecDeque;

use anydb_base::{OwnedDatum, PgNumeric, SqlType};
use anydb_plan::AggFunc;
use anydb_sql_dialect::SqlDialect;
use anydb_sql_ir::{FrameExclusion, FrameUnit, NullOrder, SortDir};
use bigdecimal::BigDecimal;
use ihash::HashMap;
use jiff::Timestamp;

use crate::{
  aggregate::AggState,
  chunk::{DEFAULT_CHUNK_ROW_CNT, DataChunk, DataRow},
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  expr::{ScalarExpr, cmp_datum, datum_text},
  operator::{ExecutorMeta, PhysExec, SortKeySpec, cmp_row, collect_all_async, row_key},
};

/// One window frame bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameBound {
  /// `UNBOUNDED PRECEDING`.
  UnboundedPreceding,
  /// `n PRECEDING`.
  Preceding(i64),
  /// `CURRENT ROW`.
  CurrentRow,
  /// `n FOLLOWING`.
  Following(i64),
  /// `UNBOUNDED FOLLOWING`.
  UnboundedFollowing,
}

/// One resolved window frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameSpec {
  /// `ROWS`, `RANGE` or `GROUPS`.
  pub unit: FrameUnit,
  /// Start bound.
  pub start: FrameBound,
  /// End bound, `None` means `CURRENT ROW`.
  pub end: Option<FrameBound>,
  /// Frame exclusion.
  pub exclusion: FrameExclusion,
}

impl FrameSpec {
  /// Default frame: unbounded preceding through the current peer group.
  pub const fn default_with_order() -> Self {
    Self {
      unit: FrameUnit::Range,
      start: FrameBound::UnboundedPreceding,
      end: Some(FrameBound::CurrentRow),
      exclusion: FrameExclusion::NoOthers,
    }
  }

  /// Whole-partition frame used when the window has no ordering.
  pub const fn whole_partition() -> Self {
    Self {
      unit: FrameUnit::Rows,
      start: FrameBound::UnboundedPreceding,
      end: Some(FrameBound::UnboundedFollowing),
      exclusion: FrameExclusion::NoOthers,
    }
  }
}

/// Window function identity with executor arguments.
#[derive(Debug, Clone)]
pub enum WindowFuncSpec {
  /// `row_number()`.
  RowNumber,
  /// `rank()`.
  Rank,
  /// `dense_rank()`.
  DenseRank,
  /// `percent_rank()`.
  PercentRank,
  /// `cume_dist()`.
  CumeDist,
  /// `ntile(n)`.
  Ntile(u32),
  /// `lag(expr, offset, default)`.
  Lag {
    /// Argument column.
    arg: usize,
    /// Row offset, at least one.
    offset: i64,
    /// Value produced past the partition edge.
    default: Option<OwnedDatum>,
  },
  /// `lead(expr, offset, default)`.
  Lead {
    /// Argument column.
    arg: usize,
    /// Row offset, at least one.
    offset: i64,
    /// Value produced past the partition edge.
    default: Option<OwnedDatum>,
  },
  /// `first_value(expr)`.
  FirstValue(usize),
  /// `last_value(expr)`.
  LastValue(usize),
  /// Aggregate over the frame reading one column slot.
  Aggregate(AggFunc, usize),
  /// Aggregate over the frame evaluating an expression or `COUNT(*)` (`None`).
  AggregateExpr(AggFunc, Option<ScalarExpr>),
  /// Two-argument aggregate over the frame (`jsonb_object_agg(k, v)` or `string_agg(v, sep)`).
  AggregatePairExpr(AggFunc, ScalarExpr, ScalarExpr),
}

/// One window item.
#[derive(Debug, Clone)]
pub struct WindowSpec {
  /// `PARTITION BY` columns.
  pub partition_col_li: Vec<usize>,
  /// `ORDER BY` keys.
  pub order_key_li: Vec<SortKeySpec>,
  /// Window function.
  pub func: WindowFuncSpec,
  /// Explicit frame, or `None` for the default.
  pub frame: Option<FrameSpec>,
}

/// Peer and group layout of one sorted partition.
struct PeerLayout {
  /// First position of the peer group owning each position.
  start_li: Vec<usize>,
  /// Exclusive end of the peer group owning each position.
  end_li: Vec<usize>,
  /// Dense group identifier of each position.
  group_id_li: Vec<usize>,
  /// Number of dense groups.
  group_cnt: usize,
}

/// Window evaluation over materialized partitions.
pub struct WindowExec {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec>,
  spec_li: Vec<WindowSpec>,
  input_col_len: usize,
  initialized: bool,
  output_li: Vec<DataRow>,
  cursor: usize,
}

impl WindowExec {
  /// Resolves server-default null placement from the dialect policy.
  #[must_use]
  pub fn with_dialect<D: SqlDialect>(mut self) -> Self {
    for spec in &mut self.spec_li {
      for key in &mut spec.order_key_li {
        *key = key.resolved::<D>();
      }
    }
    self
  }

  /// Creates the operator.
  pub fn new(
    input: Box<PhysExec>,
    spec_li: Vec<WindowSpec>,
    input_col_len: usize,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self {
      out_ty,
      input,
      spec_li,
      input_col_len,
      initialized: false,
      output_li: Vec::new(),
      cursor: 0,
    }
  }

  async fn initialize<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let row_li = collect_all_async(&mut self.input, ctx).await?;
    let mut result_li: Vec<Vec<OwnedDatum>> = row_li
      .iter()
      .map(|row| row.iter().take(self.input_col_len).cloned().collect())
      .collect();
    let mut order_map: Vec<usize> = (0..row_li.len()).collect();
    for (spec_index, spec) in self.spec_li.iter().enumerate() {
      ctx.checkpoint().await?;
      let partition_li = partition_li(&row_li, &spec.partition_col_li)?;
      let mut value_li: Vec<OwnedDatum> = vec![OwnedDatum::Null; row_li.len()];
      let frame = spec.frame.unwrap_or_else(|| {
        if spec.order_key_li.is_empty() {
          FrameSpec::whole_partition()
        } else {
          FrameSpec::default_with_order()
        }
      });
      let mut spec_order = Vec::with_capacity(row_li.len());
      for partition in partition_li {
        let mut index_li = partition;
        index_li.sort_by(|left, right| {
          row_li
            .get(*left)
            .zip(row_li.get(*right))
            .map_or(Ordering::Equal, |(left, right)| {
              cmp_row(left, right, &spec.order_key_li)
            })
        });
        let out_ty = self.out_ty.get(self.input_col_len + spec_index).copied();
        evaluate_partition(&row_li, &index_li, spec, frame, out_ty, &mut value_li)?;
        spec_order.extend(index_li);
      }
      if spec_index == 0 {
        order_map = spec_order;
      }
      for (index, value) in value_li.into_iter().enumerate() {
        if let Some(row) = result_li.get_mut(index) {
          row.push(value);
        }
      }
    }
    let mut out = Vec::with_capacity(result_li.len());
    for index in order_map {
      if let Some(mut row) = result_li.get_mut(index).map(take) {
        row.truncate(self.out_ty.len());
        out.push(row);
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

impl ExecutorMeta for WindowExec {
  fn name(&self) -> &'static str {
    "Window"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

fn partition_li(row_li: &[DataRow], partition_col_li: &[usize]) -> Result<Vec<Vec<usize>>> {
  if partition_col_li.is_empty() {
    return Ok(vec![(0..row_li.len()).collect()]);
  }
  let mut map: HashMap<Vec<u8>, usize> = HashMap::default();
  let mut out: Vec<Vec<usize>> = Vec::new();
  for (index, row) in row_li.iter().enumerate() {
    let key = row_key(row, partition_col_li)?;
    let slot = match map.get(&key) {
      Some(slot) => *slot,
      None => {
        let slot = out.len();
        map.insert(key, slot);
        out.push(Vec::new());
        slot
      }
    };
    if let Some(partition) = out.get_mut(slot) {
      partition.push(index);
    }
  }
  Ok(out)
}

fn evaluate_partition(
  row_li: &[DataRow],
  index_li: &[usize],
  spec: &WindowSpec,
  frame: FrameSpec,
  out_ty: Option<SqlType>,
  value_li: &mut [OwnedDatum],
) -> Result<()> {
  let row_cnt = index_li.len();
  let layout = peer_layout(row_li, index_li, &spec.order_key_li);
  let order_value_li = order_value_li(row_li, index_li, &spec.order_key_li);
  let part = PartitionView {
    row_li,
    index_li,
    layout: &layout,
    order_value_li: &order_value_li,
    dir: spec
      .order_key_li
      .first()
      .map_or(SortDir::Asc, |key| key.dir),
    null_order: spec
      .order_key_li
      .first()
      .map_or(NullOrder::Default, |key| key.null_order),
    row_cnt,
  };
  let frame_li = frame_li(&frame, &part);
  let frame_view = FrameView {
    part: &part,
    frame: &frame,
  };
  let sliding = frame.exclusion == FrameExclusion::NoOthers && monotone(&frame_li);
  let mut slide_state: Option<AggState> = None;
  let mut slide_start = 0usize;
  let mut slide_end = 0usize;
  let mut min_deque: VecDeque<usize> = VecDeque::new();
  let mut max_deque: VecDeque<usize> = VecDeque::new();
  for position in 0..row_cnt {
    let value = match &spec.func {
      WindowFuncSpec::RowNumber => OwnedDatum::Int8(position as i64 + 1),
      WindowFuncSpec::Rank => OwnedDatum::Int8(
        layout
          .start_li
          .get(position)
          .copied()
          .unwrap_or_default()
          .saturating_add(1) as i64,
      ),
      WindowFuncSpec::DenseRank => OwnedDatum::Int8(
        layout
          .group_id_li
          .get(position)
          .copied()
          .unwrap_or_default()
          .saturating_add(1) as i64,
      ),
      WindowFuncSpec::PercentRank => {
        let rank = layout.start_li.get(position).copied().unwrap_or_default() as f64;
        let denominator = row_cnt.saturating_sub(1) as f64;
        OwnedDatum::Float8(if denominator == 0.0 {
          0.0
        } else {
          rank / denominator
        })
      }
      WindowFuncSpec::CumeDist => {
        let peer_end = layout.end_li.get(position).copied().unwrap_or(position + 1);
        OwnedDatum::Float8(peer_end as f64 / row_cnt.max(1) as f64)
      }
      WindowFuncSpec::Ntile(bucket_cnt) => {
        let bucket = (*bucket_cnt).max(1) as usize;
        let base = row_cnt / bucket;
        let extra = row_cnt % bucket;
        let mut bucket_id = 0usize;
        let mut edge = 0usize;
        for index in 0..bucket {
          edge += base + usize::from(index < extra);
          if position < edge {
            bucket_id = index;
            break;
          }
        }
        OwnedDatum::Int8(bucket_id as i64 + 1)
      }
      WindowFuncSpec::Lag {
        arg,
        offset,
        default,
      } => {
        let target = position as i64 - (*offset).max(0);
        if target < 0 {
          default.clone().unwrap_or(OwnedDatum::Null)
        } else {
          index_li
            .get(target as usize)
            .and_then(|index| row_li.get(*index))
            .and_then(|row| row.get(*arg))
            .cloned()
            .unwrap_or(OwnedDatum::Null)
        }
      }
      WindowFuncSpec::Lead {
        arg,
        offset,
        default,
      } => {
        let target = position + (*offset).max(0) as usize;
        index_li
          .get(target)
          .and_then(|index| row_li.get(*index))
          .and_then(|row| row.get(*arg))
          .cloned()
          .or_else(|| default.clone())
          .unwrap_or(OwnedDatum::Null)
      }
      WindowFuncSpec::FirstValue(col) => {
        let (start, end) = frame_li.get(position).copied().unwrap_or((0, 0));
        first_value(&frame_view, start, end, position, *col)
      }
      WindowFuncSpec::LastValue(col) => {
        let (start, end) = frame_li.get(position).copied().unwrap_or((0, 0));
        last_value(&frame_view, start, end, position, *col)
      }
      WindowFuncSpec::Aggregate(func, col) => {
        let (start, end) = frame_li.get(position).copied().unwrap_or((0, 0));
        if frame.exclusion == FrameExclusion::NoOthers && sliding {
          match func {
            AggFunc::Min | AggFunc::Max => {
              let deque = if *func == AggFunc::Min {
                &mut min_deque
              } else {
                &mut max_deque
              };
              while slide_end < end {
                let value = cell_value(&part, slide_end, *col);
                if value.as_ref().is_none_or(OwnedDatum::is_null) {
                  slide_end += 1;
                  continue;
                }
                loop {
                  let worse = deque.back().is_some_and(|back| {
                    let back_value = cell_value(&part, *back, *col);
                    match (back_value.as_ref(), value.as_ref()) {
                      (Some(back_value), Some(value)) => {
                        let order = cmp_datum(back_value, value);
                        if *func == AggFunc::Min {
                          order != Ordering::Less
                        } else {
                          order != Ordering::Greater
                        }
                      }
                      _ => true,
                    }
                  });
                  if worse {
                    deque.pop_back();
                  } else {
                    break;
                  }
                }
                deque.push_back(slide_end);
                slide_end += 1;
              }
              while deque.front().is_some_and(|front| *front < start) {
                deque.pop_front();
              }
              deque
                .front()
                .and_then(|front| cell_value(&part, *front, *col))
                .unwrap_or(OwnedDatum::Null)
            }
            _ => {
              let state = slide_state.get_or_insert_with(|| AggState::new(*func));
              if !state.is_removable() {
                scan_aggregate(&frame_view, (start, end), position, *func, *col, out_ty)?
              } else {
                if start > slide_end {
                  // A gap between frames: the state covered nothing that the
                  // new frame needs, so reset instead of withdrawing unseen rows.
                  while slide_start < slide_end {
                    let value = cell_value(&part, slide_start, *col);
                    state.unfeed(value.as_ref())?;
                    slide_start += 1;
                  }
                  slide_start = start;
                  slide_end = start;
                } else {
                  while slide_start < start {
                    let value = cell_value(&part, slide_start, *col);
                    state.unfeed(value.as_ref())?;
                    slide_start += 1;
                  }
                }
                while slide_end < end {
                  let value = cell_value(&part, slide_end, *col);
                  state.feed(value.as_ref())?;
                  slide_end += 1;
                }
                finalize_window_agg(state, *func, out_ty)?
              }
            }
          }
        } else {
          scan_aggregate(&frame_view, (start, end), position, *func, *col, out_ty)?
        }
      }
      WindowFuncSpec::AggregateExpr(func, expr) => {
        let (start, end) = frame_li.get(position).copied().unwrap_or((0, 0));
        scan_aggregate_expr(
          &frame_view,
          (start, end),
          position,
          *func,
          expr.as_ref(),
          out_ty,
        )?
      }
      WindowFuncSpec::AggregatePairExpr(func, first, second) => {
        let (start, end) = frame_li.get(position).copied().unwrap_or((0, 0));
        scan_aggregate_pair_expr(
          &frame_view,
          (start, end),
          position,
          *func,
          (first, second),
          out_ty,
        )?
      }
    };
    if let Some(slot) = value_li.get_mut(index_li.get(position).copied().unwrap_or(0)) {
      *slot = value;
    }
  }
  Ok(())
}

/// One sorted partition together with its ordering metadata.
struct PartitionView<'a> {
  row_li: &'a [DataRow],
  index_li: &'a [usize],
  layout: &'a PeerLayout,
  order_value_li: &'a [OwnedDatum],
  dir: SortDir,
  null_order: NullOrder,
  row_cnt: usize,
}

/// Compares two order-key values exactly as the partition sort ordered them.
fn cmp_order(left: &OwnedDatum, right: &OwnedDatum, part: &PartitionView<'_>) -> Ordering {
  match (left.is_null(), right.is_null()) {
    (true, true) => Ordering::Equal,
    (true, false) => match part.null_order {
      NullOrder::First => Ordering::Less,
      NullOrder::Last => Ordering::Greater,
      NullOrder::Default => match part.dir {
        SortDir::Desc => Ordering::Less,
        SortDir::Asc | SortDir::Default => Ordering::Greater,
      },
    },
    (false, true) => match part.null_order {
      NullOrder::First => Ordering::Greater,
      NullOrder::Last => Ordering::Less,
      NullOrder::Default => match part.dir {
        SortDir::Desc => Ordering::Greater,
        SortDir::Asc | SortDir::Default => Ordering::Less,
      },
    },
    (false, false) => {
      let order = cmp_datum(left, right);
      if part.dir == SortDir::Desc {
        order.reverse()
      } else {
        order
      }
    }
  }
}

/// One partition plus the frame applied to it.
struct FrameView<'a> {
  part: &'a PartitionView<'a>,
  frame: &'a FrameSpec,
}

fn cell_value(part: &PartitionView<'_>, position: usize, col: usize) -> Option<OwnedDatum> {
  part
    .index_li
    .get(position)
    .and_then(|index| part.row_li.get(*index))
    .and_then(|row| row.get(col))
    .cloned()
}

/// Finalizes a window aggregate against the declared output type.
fn finalize_window_agg(
  state: &AggState,
  func: AggFunc,
  out_ty: Option<SqlType>,
) -> Result<OwnedDatum> {
  match out_ty {
    Some(ty) => state.finalize_typed(func, ty),
    None => state.finalize(func),
  }
}

fn scan_aggregate(
  frame_view: &FrameView<'_>,
  range: (usize, usize),
  position: usize,
  func: AggFunc,
  col: usize,
  out_ty: Option<SqlType>,
) -> Result<OwnedDatum> {
  let (start, end) = range;
  let part = frame_view.part;
  let mut state = AggState::new(func);
  for offset in start..end {
    if excluded(offset, position, frame_view.frame, part.layout) {
      continue;
    }
    let value = cell_value(part, offset, col);
    state.feed(value.as_ref())?;
  }
  finalize_window_agg(&state, func, out_ty)
}

fn scan_aggregate_expr(
  frame_view: &FrameView<'_>,
  range: (usize, usize),
  position: usize,
  func: AggFunc,
  expr: Option<&ScalarExpr>,
  out_ty: Option<SqlType>,
) -> Result<OwnedDatum> {
  let (start, end) = range;
  let part = frame_view.part;
  let mut state = AggState::new(func);
  for offset in start..end {
    if excluded(offset, position, frame_view.frame, part.layout) {
      continue;
    }
    let value = match expr {
      Some(expr) => {
        let row_index = part.index_li.get(offset).copied().unwrap_or(0);
        match part.row_li.get(row_index) {
          Some(row) => Some(expr.eval(row)?),
          None => None,
        }
      }
      None => None,
    };
    state.feed(value.as_ref())?;
  }
  finalize_window_agg(&state, func, out_ty)
}

fn scan_aggregate_pair_expr(
  frame_view: &FrameView<'_>,
  range: (usize, usize),
  position: usize,
  func: AggFunc,
  pair: (&ScalarExpr, &ScalarExpr),
  out_ty: Option<SqlType>,
) -> Result<OwnedDatum> {
  let (start, end) = range;
  let (first, second) = pair;
  let part = frame_view.part;
  let mut state = AggState::new(func);
  for offset in start..end {
    if excluded(offset, position, frame_view.frame, part.layout) {
      continue;
    }
    let Some(row) = part
      .index_li
      .get(offset)
      .and_then(|row_index| part.row_li.get(*row_index))
    else {
      continue;
    };
    let first_val = first.eval(row)?;
    let second_val = second.eval(row)?;
    match func {
      AggFunc::JsonbObjectAgg => {
        if !first_val.is_null() {
          state.feed_pair(datum_text(&first_val), second_val);
        }
      }
      AggFunc::StringAgg => {
        if second_val.is_null() {
          continue;
        }
        if let AggState::StringAgg { delim, .. } = &mut state
          && delim.is_none()
        {
          *delim = Some(datum_text(&second_val));
        }
        state.feed(Some(&first_val))?;
      }
      _ => state.feed(Some(&first_val))?,
    }
  }
  finalize_window_agg(&state, func, out_ty)
}

fn first_value(
  frame_view: &FrameView<'_>,
  start: usize,
  end: usize,
  position: usize,
  col: usize,
) -> OwnedDatum {
  let part = frame_view.part;
  for offset in start..end {
    if excluded(offset, position, frame_view.frame, part.layout) {
      continue;
    }
    return cell_value(part, offset, col).unwrap_or(OwnedDatum::Null);
  }
  OwnedDatum::Null
}

fn last_value(
  frame_view: &FrameView<'_>,
  start: usize,
  end: usize,
  position: usize,
  col: usize,
) -> OwnedDatum {
  let part = frame_view.part;
  if end <= start {
    return OwnedDatum::Null;
  }
  for offset in (start..end).rev() {
    if excluded(offset, position, frame_view.frame, part.layout) {
      continue;
    }
    return cell_value(part, offset, col).unwrap_or(OwnedDatum::Null);
  }
  OwnedDatum::Null
}

fn peer_layout(row_li: &[DataRow], index_li: &[usize], key_li: &[SortKeySpec]) -> PeerLayout {
  let row_cnt = index_li.len();
  let mut start_li = vec![0usize; row_cnt];
  let mut end_li = vec![0usize; row_cnt];
  let mut group_id_li = vec![0usize; row_cnt];
  if row_cnt == 0 {
    return PeerLayout {
      start_li,
      end_li,
      group_id_li,
      group_cnt: 0,
    };
  }
  let mut group_start = 0usize;
  let mut group_id = 0usize;
  for position in 1..row_cnt {
    let previous = index_li
      .get(position - 1)
      .and_then(|index| row_li.get(*index));
    let current = index_li.get(position).and_then(|index| row_li.get(*index));
    if let (Some(previous), Some(current)) = (previous, current)
      && cmp_row(previous, current, key_li) != Ordering::Equal
    {
      for slot in start_li.iter_mut().take(position).skip(group_start) {
        *slot = group_start;
      }
      for slot in end_li.iter_mut().take(position).skip(group_start) {
        *slot = position;
      }
      group_start = position;
      group_id += 1;
    }
    if let Some(slot) = group_id_li.get_mut(position) {
      *slot = group_id;
    }
  }
  for slot in start_li.iter_mut().skip(group_start) {
    *slot = group_start;
  }
  for slot in end_li.iter_mut().skip(group_start) {
    *slot = row_cnt;
  }
  PeerLayout {
    start_li,
    end_li,
    group_id_li,
    group_cnt: group_id + 1,
  }
}

fn order_value_li(
  row_li: &[DataRow],
  index_li: &[usize],
  key_li: &[SortKeySpec],
) -> Vec<OwnedDatum> {
  let Some(key) = key_li.first() else {
    return Vec::new();
  };
  index_li
    .iter()
    .map(|index| {
      row_li
        .get(*index)
        .and_then(|row| row.get(key.col))
        .cloned()
        .unwrap_or(OwnedDatum::Null)
    })
    .collect()
}

fn frame_li(frame: &FrameSpec, part: &PartitionView<'_>) -> Vec<(usize, usize)> {
  (0..part.row_cnt)
    .map(|position| frame_range(position, frame, part))
    .collect()
}

fn frame_range(position: usize, frame: &FrameSpec, part: &PartitionView<'_>) -> (usize, usize) {
  let start = match frame.unit {
    FrameUnit::Rows => bound_row_position(frame.start, position, part.row_cnt, false),
    FrameUnit::Range => bound_range_position(frame.start, position, part, false),
    FrameUnit::Groups => bound_group_position(frame.start, position, part.layout, false),
  };
  let end_bound = frame.end.unwrap_or(FrameBound::CurrentRow);
  let end = match frame.unit {
    FrameUnit::Rows => bound_row_position(end_bound, position, part.row_cnt, true),
    FrameUnit::Range => bound_range_position(end_bound, position, part, true),
    FrameUnit::Groups => bound_group_position(end_bound, position, part.layout, true),
  };
  let start = start.clamp(0, part.row_cnt as i64) as usize;
  let end = end.clamp(0, part.row_cnt as i64) as usize;
  if end < start {
    (start, start)
  } else {
    (start, end)
  }
}

/// Signed row offset; an end bound `n PRECEDING` may land before the frame
/// start, which yields an empty frame instead of clamping to row zero.
fn bound_row_position(bound: FrameBound, position: usize, row_cnt: usize, is_end: bool) -> i64 {
  let position = position as i64;
  match bound {
    FrameBound::UnboundedPreceding => 0,
    FrameBound::Preceding(offset) => {
      if is_end {
        position.saturating_sub(offset.max(0)).saturating_add(1)
      } else {
        position.saturating_sub(offset.max(0))
      }
    }
    FrameBound::CurrentRow => {
      if is_end {
        position.saturating_add(1)
      } else {
        position
      }
    }
    FrameBound::Following(offset) => position
      .saturating_add(offset.max(0))
      .saturating_add(i64::from(is_end)),
    FrameBound::UnboundedFollowing => row_cnt as i64,
  }
}

fn bound_group_position(
  bound: FrameBound,
  position: usize,
  layout: &PeerLayout,
  is_end: bool,
) -> i64 {
  let current_group = layout.group_id_li.get(position).copied().unwrap_or(0) as i64;
  let group_cnt = layout.group_cnt as i64;
  let target = match bound {
    FrameBound::UnboundedPreceding => 0,
    FrameBound::CurrentRow => current_group,
    FrameBound::UnboundedFollowing => group_cnt,
    FrameBound::Preceding(offset) => current_group.saturating_sub(offset.max(0)),
    FrameBound::Following(offset) => current_group.saturating_add(offset.max(0)).min(group_cnt),
  };
  let boundary = if is_end { target + 1 } else { target };
  if boundary <= 0 {
    return 0;
  }
  layout
    .group_id_li
    .partition_point(|id| (*id as i64) < boundary) as i64
}

fn bound_range_position(
  bound: FrameBound,
  position: usize,
  part: &PartitionView<'_>,
  is_end: bool,
) -> i64 {
  let current = part
    .order_value_li
    .get(position)
    .unwrap_or(&OwnedDatum::Null);
  if part.order_value_li.is_empty() || current.is_null() {
    return bound_range_peer_position(bound, position, part, is_end);
  }
  match bound {
    FrameBound::UnboundedPreceding => 0,
    FrameBound::UnboundedFollowing => part.row_cnt as i64,
    FrameBound::CurrentRow => {
      if is_end {
        part
          .layout
          .end_li
          .get(position)
          .copied()
          .unwrap_or(position + 1) as i64
      } else {
        part
          .layout
          .start_li
          .get(position)
          .copied()
          .unwrap_or(position) as i64
      }
    }
    FrameBound::Preceding(offset) | FrameBound::Following(offset) => {
      let forward = matches!(bound, FrameBound::Following(_));
      let sign = if forward != (part.dir == SortDir::Desc) {
        1
      } else {
        -1
      };
      let delta = offset.max(0) * sign;
      let Some(target) = offset_datum(current, delta) else {
        return bound_range_peer_position(bound, position, part, is_end);
      };
      // `RANGE` frames compare values in the ordering domain, so the boundary
      // is a binary search over the `ORDER BY` values rather than a peer scan.
      let found = if is_end {
        part
          .order_value_li
          .partition_point(|value| cmp_order(value, &target, part) != Ordering::Greater)
      } else {
        part
          .order_value_li
          .partition_point(|value| cmp_order(value, &target, part) == Ordering::Less)
      };
      found as i64
    }
  }
}

/// Fallback `RANGE` boundary for `NULL`, descending order or unsupported
/// offset arithmetic: use the peer group instead of a value search.
fn bound_range_peer_position(
  bound: FrameBound,
  position: usize,
  part: &PartitionView<'_>,
  is_end: bool,
) -> i64 {
  let current = part
    .order_value_li
    .get(position)
    .unwrap_or(&OwnedDatum::Null);
  match bound {
    FrameBound::UnboundedPreceding => 0,
    FrameBound::UnboundedFollowing => part.row_cnt as i64,
    FrameBound::CurrentRow => {
      if is_end {
        part
          .layout
          .end_li
          .get(position)
          .copied()
          .unwrap_or(position + 1) as i64
      } else {
        part
          .layout
          .start_li
          .get(position)
          .copied()
          .unwrap_or(position) as i64
      }
    }
    _ => {
      if current.is_null() {
        bound_range_peer_position(FrameBound::CurrentRow, position, part, is_end)
      } else if is_end {
        part
          .layout
          .end_li
          .get(position)
          .copied()
          .unwrap_or(position + 1) as i64
      } else {
        part
          .layout
          .start_li
          .get(position)
          .copied()
          .unwrap_or(position) as i64
      }
    }
  }
}

fn offset_datum(value: &OwnedDatum, delta: i64) -> Option<OwnedDatum> {
  Some(match value {
    OwnedDatum::Int1(value) => OwnedDatum::Int1(
      i8::try_from(i64::from(*value).saturating_add(delta)).unwrap_or(if delta < 0 {
        i8::MIN
      } else {
        i8::MAX
      }),
    ),
    OwnedDatum::Int2(value) => OwnedDatum::Int2(
      i16::try_from(i64::from(*value).saturating_add(delta)).unwrap_or(if delta < 0 {
        i16::MIN
      } else {
        i16::MAX
      }),
    ),
    OwnedDatum::Int4(value) => OwnedDatum::Int4(
      i32::try_from(i64::from(*value).saturating_add(delta)).unwrap_or(if delta < 0 {
        i32::MIN
      } else {
        i32::MAX
      }),
    ),
    OwnedDatum::Int8(value) => OwnedDatum::Int8(value.saturating_add(delta)),
    OwnedDatum::Uint1(value) => OwnedDatum::Uint1(
      u8::try_from(i64::from(*value).saturating_add(delta)).unwrap_or(if delta < 0 {
        u8::MIN
      } else {
        u8::MAX
      }),
    ),
    OwnedDatum::Uint2(value) => OwnedDatum::Uint2(
      u16::try_from(i64::from(*value).saturating_add(delta)).unwrap_or(if delta < 0 {
        u16::MIN
      } else {
        u16::MAX
      }),
    ),
    OwnedDatum::Uint4(value) => OwnedDatum::Uint4(
      u32::try_from(i64::from(*value).saturating_add(delta)).unwrap_or(if delta < 0 {
        u32::MIN
      } else {
        u32::MAX
      }),
    ),
    OwnedDatum::Uint8(value) => OwnedDatum::Uint8(
      u64::try_from(i128::from(*value) + i128::from(delta)).unwrap_or(if delta < 0 {
        u64::MIN
      } else {
        u64::MAX
      }),
    ),
    OwnedDatum::Int128(value) => OwnedDatum::Int128(value.saturating_add(i128::from(delta))),
    OwnedDatum::Uint128(value) => OwnedDatum::Uint128(
      u128::try_from(i128::try_from(*value).unwrap_or(i128::MAX) + i128::from(delta))
        .unwrap_or(if delta < 0 { u128::MIN } else { u128::MAX }),
    ),
    OwnedDatum::Float4(value) => OwnedDatum::Float4(*value + delta as f32),
    OwnedDatum::Float8(value) => OwnedDatum::Float8(*value + delta as f64),
    OwnedDatum::Numeric(value) => {
      let decimal = value.to_big_decimal()?;
      OwnedDatum::Numeric(PgNumeric::finite(decimal + BigDecimal::from(delta)))
    }
    OwnedDatum::Date(value) => {
      OwnedDatum::Date(i32::try_from(i64::from(*value).saturating_add(delta)).ok()?)
    }
    OwnedDatum::Time(value) => OwnedDatum::Time(value.saturating_add(delta)),
    OwnedDatum::Timestamp(value) => OwnedDatum::Timestamp(
      Timestamp::from_microsecond(value.as_microsecond().saturating_add(delta)).ok()?,
    ),
    _ => return None,
  })
}

fn excluded(offset: usize, position: usize, frame: &FrameSpec, layout: &PeerLayout) -> bool {
  let current_group = layout.group_id_li.get(position).copied().unwrap_or(0);
  let offset_group = layout.group_id_li.get(offset).copied().unwrap_or(0);
  match frame.exclusion {
    FrameExclusion::NoOthers => false,
    FrameExclusion::CurrentRow => offset == position,
    FrameExclusion::Group => offset_group == current_group,
    FrameExclusion::Ties => offset_group == current_group && offset != position,
  }
}

/// Whether both frame edges only move forward as the row cursor advances.
fn monotone(frame_li: &[(usize, usize)]) -> bool {
  frame_li.windows(2).all(|pair| match pair {
    [left, right] => left.0 <= right.0 && left.1 <= right.1,
    _ => true,
  })
}

/// Computes the default window frame for one item.
pub fn default_frame(order_key_li: &[SortKeySpec]) -> FrameSpec {
  if order_key_li.is_empty() {
    FrameSpec::whole_partition()
  } else {
    FrameSpec::default_with_order()
  }
}

/// Compares two values as window ordering does; useful to tests.
pub fn same_peer(left: &OwnedDatum, right: &OwnedDatum) -> bool {
  cmp_datum(left, right) == Ordering::Equal
}

/// Rejects a frame whose bounds cannot describe a range.
pub fn validate_frame(frame: FrameSpec) -> Result<()> {
  let start_rank = bound_rank(frame.start);
  let end_rank = bound_rank(frame.end.unwrap_or(FrameBound::CurrentRow));
  if start_rank > end_rank {
    return Err(Error::Invalid("window frame start is after its end"));
  }
  Ok(())
}

fn bound_rank(bound: FrameBound) -> i32 {
  match bound {
    FrameBound::UnboundedPreceding => i32::MIN,
    FrameBound::Preceding(offset) => -i32::try_from(offset).unwrap_or(i32::MAX),
    FrameBound::CurrentRow => 0,
    FrameBound::Following(offset) => i32::try_from(offset).unwrap_or(i32::MAX),
    FrameBound::UnboundedFollowing => i32::MAX,
  }
}
