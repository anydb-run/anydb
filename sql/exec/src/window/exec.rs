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
pub struct WindowExec<B: KvClient = TiKvClient> {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec<B>>,
  spec_li: Vec<WindowSpec>,
  input_col_len: usize,
  initialized: bool,
  output_li: Vec<DataRow>,
  cursor: usize,
}

impl<B: KvClient> WindowExec<B> {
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
    input: Box<PhysExec<B>>,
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
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let row_li = collect_all_async(&mut self.input, ctx).await?;
    ensure_work_mem(
      row_li
        .len()
        .saturating_mul(self.out_ty.len().max(1))
        .saturating_mul(size_of::<OwnedDatum>()),
      ctx.work_mem,
    )?;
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
        ctx.checkpoint().await?;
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
        evaluate_partition(
          &row_li,
          &index_li,
          spec,
          frame,
          PartitionOut {
            out_ty,
            value_li: &mut value_li,
          },
          ctx,
        )?;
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

  /// Restarts the input scan and clears the materialized window output.
  pub fn reset(&mut self) -> Result<()> {
    self.input.reset()?;
    self.initialized = false;
    self.output_li.clear();
    self.cursor = 0;
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if !self.initialized {
      self.initialize(ctx).await?;
    }
    ctx.checkpoint().await?;
    if self.cursor >= self.output_li.len() {
      return Ok(None);
    }
    let Some(row_li) = take_row_slice(&mut self.output_li, &mut self.cursor) else {
      return Ok(None);
    };
    Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), row_li)?))
  }
}

impl<B: KvClient> ExecutorMeta for WindowExec<B> {
  fn name(&self) -> &'static str {
    "Window"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Shifts one partition position by a signed offset without wrapping.
fn shifted_position(position: usize, offset: i64) -> Option<usize> {
  if offset >= 0 {
    position.checked_add(usize::try_from(offset).ok()?)
  } else {
    position.checked_sub(usize::try_from(offset.unsigned_abs()).ok()?)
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

struct PartitionOut<'a> {
  out_ty: Option<SqlType>,
  value_li: &'a mut [OwnedDatum],
}

fn evaluate_partition<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  row_li: &[DataRow],
  index_li: &[usize],
  spec: &WindowSpec,
  frame: FrameSpec,
  out: PartitionOut<'_>,
  ctx: &ExecContext<D, P, B>,
) -> Result<()> {
  let PartitionOut { out_ty, value_li } = out;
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
  let frame_li = frame_li(&frame, &part)?;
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
  for (position, range) in frame_li.iter().copied().enumerate() {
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
        // O(1) closed form; the first `extra` buckets hold `base + 1` rows.
        let big = extra.saturating_mul(base.saturating_add(1));
        let bucket_id = if position < big {
          position / base.saturating_add(1)
        } else {
          extra + (position - big) / base.max(1)
        };
        OwnedDatum::Int8(bucket_id as i64 + 1)
      }
      WindowFuncSpec::Lag {
        arg,
        offset,
        default,
      } => match offset
        .checked_neg()
        .and_then(|signed| shifted_position(position, signed))
      {
        Some(target) => index_li
          .get(target)
          .and_then(|index| row_li.get(*index))
          .and_then(|row| row.get(*arg))
          .cloned()
          .unwrap_or(OwnedDatum::Null),
        None => default.clone().unwrap_or(OwnedDatum::Null),
      },
      WindowFuncSpec::Lead {
        arg,
        offset,
        default,
      } => match shifted_position(position, *offset) {
        Some(target) => index_li
          .get(target)
          .and_then(|index| row_li.get(*index))
          .and_then(|row| row.get(*arg))
          .cloned()
          .or_else(|| default.clone())
          .unwrap_or(OwnedDatum::Null),
        None => default.clone().unwrap_or(OwnedDatum::Null),
      },
      WindowFuncSpec::FirstValue(col) => {
        let (start, end) = range;
        first_value(&frame_view, start, end, position, *col)
      }
      WindowFuncSpec::LastValue(col) => {
        let (start, end) = range;
        last_value(&frame_view, start, end, position, *col)
      }
      WindowFuncSpec::Aggregate(func, col) => {
        let (start, end) = range;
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
        let (start, end) = range;
        if frame.exclusion == FrameExclusion::NoOthers && sliding {
          match func {
            AggFunc::Min | AggFunc::Max => {
              let deque = if *func == AggFunc::Min {
                &mut min_deque
              } else {
                &mut max_deque
              };
              while slide_end < end {
                let value = eval_expr_at(&part, slide_end, expr.as_ref(), ctx)?;
                let Some(value) = value.filter(|value| !value.is_null()) else {
                  slide_end += 1;
                  continue;
                };
                while let Some(back) = deque.back().copied() {
                  let back_value = eval_expr_at(&part, back, expr.as_ref(), ctx)?;
                  let worse = match back_value.as_ref().filter(|value| !value.is_null()) {
                    Some(back_value) => {
                      let order = cmp_datum(back_value, &value);
                      if *func == AggFunc::Min {
                        order != Ordering::Less
                      } else {
                        order != Ordering::Greater
                      }
                    }
                    None => true,
                  };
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
              match deque.front().copied() {
                Some(front) => {
                  eval_expr_at(&part, front, expr.as_ref(), ctx)?.unwrap_or(OwnedDatum::Null)
                }
                None => OwnedDatum::Null,
              }
            }
            _ => {
              let state = slide_state.get_or_insert_with(|| AggState::new(*func));
              if !state.is_removable() {
                scan_aggregate_expr(
                  &frame_view,
                  FramePos {
                    start,
                    end,
                    position,
                  },
                  *func,
                  expr.as_ref(),
                  out_ty,
                  ctx,
                )?
              } else {
                if start > slide_end {
                  while slide_start < slide_end {
                    let value = eval_expr_at(&part, slide_start, expr.as_ref(), ctx)?;
                    state.unfeed(value.as_ref())?;
                    slide_start += 1;
                  }
                  slide_start = start;
                  slide_end = start;
                } else {
                  while slide_start < start {
                    let value = eval_expr_at(&part, slide_start, expr.as_ref(), ctx)?;
                    state.unfeed(value.as_ref())?;
                    slide_start += 1;
                  }
                }
                while slide_end < end {
                  let value = eval_expr_at(&part, slide_end, expr.as_ref(), ctx)?;
                  state.feed(value.as_ref())?;
                  slide_end += 1;
                }
                finalize_window_agg(state, *func, out_ty)?
              }
            }
          }
        } else {
          scan_aggregate_expr(
            &frame_view,
            FramePos {
              start,
              end,
              position,
            },
            *func,
            expr.as_ref(),
            out_ty,
            ctx,
          )?
        }
      }
      WindowFuncSpec::AggregatePairExpr(func, first, second) => {
        let (start, end) = range;
        scan_aggregate_pair_expr(
          &frame_view,
          FramePos {
            start,
            end,
            position,
          },
          *func,
          (first, second),
          out_ty,
          ctx,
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

/// Evaluates one window aggregate argument at a partition position.
fn eval_expr_at<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  part: &PartitionView<'_>,
  position: usize,
  expr: Option<&ScalarExpr>,
  ctx: &ExecContext<D, P, B>,
) -> Result<Option<OwnedDatum>> {
  let Some(expr) = expr else {
    return Ok(None);
  };
  let Some(row) = part
    .index_li
    .get(position)
    .and_then(|index| part.row_li.get(*index))
  else {
    return Ok(None);
  };
  Ok(Some(expr.eval_in(row, ctx)?))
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
    Some(ty) => state.finalize_typed(func, ty, &[], None),
    None => state.finalize(func, &[]),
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

#[derive(Clone, Copy)]
struct FramePos {
  start: usize,
  end: usize,
  position: usize,
}

fn scan_aggregate_expr<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  frame_view: &FrameView<'_>,
  pos: FramePos,
  func: AggFunc,
  expr: Option<&ScalarExpr>,
  out_ty: Option<SqlType>,
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  let FramePos {
    start,
    end,
    position,
  } = pos;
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
          Some(row) => Some(expr.eval_in(row, ctx)?),
          None => None,
        }
      }
      None => None,
    };
    state.feed(value.as_ref())?;
  }
  finalize_window_agg(&state, func, out_ty)
}
