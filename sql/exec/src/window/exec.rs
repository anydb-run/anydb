use core::{mem::size_of, slice::from_ref};

use anydb_base::SqlDiag;

use crate::{
  chunk::ensure_work_mem, expr::Predicate, operator::effective_work_mem, scan::datum_to_i64,
};

#[path = "exec/spec.rs"]
mod spec;

include!("spill.rs");

pub use spec::{FrameBound, FrameSpec, WindowFuncSpec, WindowSpec};

/// Running memory charge for one [`WindowExec::eval_batch`] call.
struct EvalMem {
  used: usize,
  limit: usize,
}

impl EvalMem {
  fn new(used: usize, limit: usize) -> Result<Self> {
    ensure_work_mem(used, limit)?;
    Ok(Self { used, limit })
  }

  fn charge(&mut self, bytes: usize) -> Result<()> {
    let next = self.used.saturating_add(bytes);
    ensure_work_mem(next, self.limit)?;
    self.used = next;
    Ok(())
  }

  fn release(&mut self, bytes: usize) {
    self.used = self.used.saturating_sub(bytes);
  }
}

/// Heap plus inline bytes of a vector's payload and header.
fn window_vec_byte(len: usize, elem_size: usize) -> usize {
  len.saturating_mul(elem_size).saturating_add(24)
}

/// Partition index groups and the bytes retained by their key map.
type PartitionIndexResult = (Vec<Vec<usize>>, usize);

/// Estimated heap bytes of one partition-key map entry.
fn window_key_byte(key_len: usize) -> usize {
  key_len
    .saturating_add(size_of::<Vec<u8>>())
    .saturating_add(40)
}

/// Bytes added to a row when one computed value is appended to it.
fn value_work_mem_byte(value: &OwnedDatum) -> usize {
  row_work_mem_byte(from_ref(value)).saturating_sub(24)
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

/// Window evaluation over materialized or hash-partitioned spilled partitions.
pub struct WindowExec<B: KvClient = TiKvClient> {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec<B>>,
  spec_li: Vec<WindowSpec>,
  input_col_len: usize,
  spill: Option<SpillManager<SpillBackend>>,
  work_mem: usize,
  spilling: bool,
  spill_state: Option<Box<WindowSpillState>>,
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
      spill: None,
      work_mem: usize::MAX,
      spilling: false,
      spill_state: None,
      initialized: false,
      output_li: Vec::new(),
      cursor: 0,
    }
  }

  /// Uses a caller-provided device for hash-partitioned window evaluation.
  pub fn with_spill(mut self, spill: SpillManager<SpillBackend>) -> Self {
    self.spill = Some(spill);
    self
  }

  /// Replaces the memory budget before switching to hash-partitioned spill.
  pub const fn with_work_mem(mut self, work_mem: usize) -> Self {
    self.work_mem = work_mem;
    self
  }

  async fn eval_batch<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    mut row_li: Vec<DataRow>,
    sort_base_byte: usize,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Vec<DataRow>> {
    let budget = effective_work_mem(self.work_mem, ctx);
    let mut mem = EvalMem::new(sort_base_byte, budget)?;
    let _mem_guard = ctx.reserve_mem(sort_base_byte)?;
    let row_cnt = row_li.len();
    mem.charge(window_vec_byte(row_cnt, size_of::<DataRow>()))?;
    let mut order_map: Vec<usize> = if self.spec_li.is_empty() {
      let order_cost = window_vec_byte(row_cnt, size_of::<usize>());
      mem.charge(order_cost)?;
      (0..row_cnt).collect()
    } else {
      Vec::new()
    };
    let mut first_order: Option<Vec<usize>> = None;
    for (spec_index, spec) in self.spec_li.iter().enumerate() {
      ctx.checkpoint().await?;
      let has_range = spec.frame.is_some_and(|frame| frame.has_range_offset());
      let layout_cost = row_cnt
        .saturating_mul(5 * size_of::<usize>())
        .saturating_add((if has_range { 5 } else { 4 }) * size_of::<Vec<usize>>())
        .saturating_add(if has_range {
          row_cnt.saturating_mul(size_of::<OwnedDatum>())
        } else {
          0
        });
      mem.charge(layout_cost)?;
      let (partition_li, map_byte) = partition_li(&row_li, &spec.partition_col_li, &mut mem, ctx)?;
      mem.release(map_byte);
      let value_cost = window_vec_byte(row_cnt, size_of::<OwnedDatum>());
      mem.charge(value_cost)?;
      let mut value_li: Vec<OwnedDatum> = vec![OwnedDatum::Null; row_cnt];
      let frame = match spec.frame {
        Some(frame) => frame,
        None => default_frame(&spec.order_key_li),
      };
      if spec_index == 0 {
        let order_cost = window_vec_byte(row_cnt, size_of::<usize>());
        mem.charge(order_cost)?;
        first_order = Some(Vec::with_capacity(row_cnt));
      }
      for partition in partition_li {
        ctx.checkpoint().await?;
        let mut index_li = partition;
        let part_cost = index_li
          .len()
          .saturating_mul(size_of::<usize>())
          .saturating_add(size_of::<Vec<usize>>());
        let mut cmp = |left: &usize, right: &usize| {
          row_li
            .get(*left)
            .zip(row_li.get(*right))
            .map_or(Ordering::Equal, |(left, right)| {
              cmp_row(left, right, &spec.order_key_li)
            })
        };
        match try_sort_by(
          &mut index_li,
          &mut cmp,
          || ctx.checkpoint_sync(),
          Some((mem.used, budget)),
        ) {
          Err(Error::WorkMemExceeded) => {
            try_sort_by_in_place(&mut index_li, &mut cmp, || ctx.checkpoint_sync())?
          }
          outcome => outcome?,
        }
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
        if spec_index == 0
          && let Some(order) = first_order.as_mut()
        {
          order.extend(index_li);
        }
        mem.release(part_cost);
      }
      for (index, value) in value_li.into_iter().enumerate() {
        ctx.tick(index)?;
        if let Some(row) = row_li.get_mut(index) {
          let value_byte = value_work_mem_byte(&value);
          mem.charge(value_byte)?;
          row.push(value);
        }
      }
      mem.release(value_cost);
      mem.release(layout_cost);
    }
    if let Some(order) = first_order {
      order_map = order;
    }
    let mut out = Vec::with_capacity(row_li.len());
    for (output_index, index) in order_map.into_iter().enumerate() {
      ctx.tick(output_index)?;
      if let Some(mut row) = row_li.get_mut(index).map(take) {
        let before = row_work_mem_byte(&row);
        row.truncate(self.out_ty.len());
        let after = row_work_mem_byte(&row);
        if before > after {
          mem.release(before - after);
        }
        out.push(row);
      }
    }
    Ok(out)
  }

  async fn initialize<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    for spec in &self.spec_li {
      let frame = match spec.frame {
        Some(frame) => frame,
        None => default_frame(&spec.order_key_li),
      };
      if frame.has_range_offset() {
        // Offset frames need the declared ordering types; other frames skip
        // the schema lookup and per-key allocation.
        let input_ty_li = self.input.schema();
        let order_ty_li: Vec<SqlType> = spec
          .order_key_li
          .iter()
          .map(|key| match input_ty_li.get(key.col).copied() {
            Some(ty) => ty,
            None => SqlType::Unknown,
          })
          .collect();
        validate_frame(frame, &spec.order_key_li, &order_ty_li)?;
      } else {
        validate_frame(frame, &spec.order_key_li, &[])?;
      }
    }
    let budget = effective_work_mem(self.work_mem, ctx);
    let shared_part = shared_partition_col_li(&self.spec_li).map(<[usize]>::to_vec);
    if !self.can_spill(ctx) || shared_part.is_none() {
      let row_li = collect_work_mem_async(&mut self.input, ctx, budget).await?;
      let sort_base_byte = row_li.iter().fold(0usize, |used, row| {
        used.saturating_add(row_work_mem_byte(row))
      });
      self.output_li = self.eval_batch(row_li, sort_base_byte, ctx).await?;
      self.initialized = true;
      return Ok(());
    }
    let Some(part_col_li) = shared_part else {
      return Err(Error::WorkMemExceeded);
    };
    let mut row_li = Vec::new();
    let mut sort_base_byte = 0usize;
    let mut mem_guard = ctx.reserve_mem(0)?;
    while let Some(chunk) = Box::pin(self.input.next_chunk(ctx)).await? {
      ctx.checkpoint().await?;
      for row_idx in 0..chunk.row_len() {
        ctx.tick(row_idx)?;
        let Some(row) = chunk.row(row_idx) else {
          continue;
        };
        let row_byte = row_work_mem_byte(&row);
        let next_byte = sort_base_byte.saturating_add(row_byte);
        if next_byte > budget
          || ctx.mem_pressure().should_spill()
          || mem_guard.grow(row_byte).is_err()
        {
          drop(mem_guard);
          let input_ty = self.input.schema().to_vec();
          row_li.push(row);
          return self
            .start_spill(
              input_ty,
              part_col_li,
              row_li,
              Some((chunk, row_idx.saturating_add(1))),
              ctx,
            )
            .await;
        }
        sort_base_byte = next_byte;
        row_li.push(row);
      }
    }
    drop(mem_guard);
    self.output_li = self.eval_batch(row_li, sort_base_byte, ctx).await?;
    self.initialized = true;
    Ok(())
  }

  /// Restarts the input scan and clears the materialized window output.
  pub fn reset(&mut self) -> Result<()> {
    self.input.reset()?;
    if let Some(spill) = self.spill.as_mut() {
      spill.clear();
    }
    if let Some(mut state) = self.spill_state.take() {
      state.drop_all_runs();
    }
    self.spilling = false;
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
    if self.spilling {
      return self.next_spill_chunk(ctx).await;
    }
    ctx.checkpoint().await?;
    if self.cursor >= self.output_li.len() {
      self.output_li.clear();
      self.output_li.shrink_to_fit();
      self.cursor = 0;
      return Ok(None);
    }
    let Some(row_li) = take_row_slice(&mut self.output_li, &mut self.cursor) else {
      return Ok(None);
    };
    if self.cursor >= self.output_li.len() {
      self.output_li.clear();
      self.output_li.shrink_to_fit();
      self.cursor = 0;
    }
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

fn partition_li<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  row_li: &[DataRow],
  partition_col_li: &[usize],
  mem: &mut EvalMem,
  ctx: &ExecContext<D, P, B>,
) -> Result<PartitionIndexResult> {
  if partition_col_li.is_empty() {
    mem.charge(size_of::<Vec<usize>>())?;
    mem.charge(row_li.len().saturating_mul(size_of::<usize>()))?;
    let mut partition = Vec::with_capacity(row_li.len());
    for index in 0..row_li.len() {
      ctx.tick(index)?;
      partition.push(index);
    }
    return Ok((vec![partition], 0));
  }
  let mut map: HashMap<Vec<u8>, usize> = HashMap::default();
  let mut out: Vec<Vec<usize>> = Vec::new();
  let mut map_byte = 0usize;
  for (index, row) in row_li.iter().enumerate() {
    ctx.tick(index)?;
    let key = row_key(row, partition_col_li)?;
    let slot = match map.get(&key) {
      Some(slot) => *slot,
      None => {
        let slot = out.len();
        let key_cost = window_key_byte(key.len());
        mem.charge(key_cost)?;
        map_byte = map_byte.saturating_add(key_cost);
        mem.charge(size_of::<Vec<usize>>())?;
        map.insert(key, slot);
        out.push(Vec::new());
        slot
      }
    };
    mem.charge(size_of::<usize>())?;
    if let Some(partition) = out.get_mut(slot) {
      partition.push(index);
    }
  }
  Ok((out, map_byte))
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
  let mut step = StepCounter::new();
  let layout = peer_layout(row_li, index_li, &spec.order_key_li, ctx, &mut step)?;
  let (order_value_li, dir, null_order) = if frame.has_range_offset() {
    // `initialize` validates this invariant before reading input; the check
    // stays here so direct partition callers cannot index past or unwrap a
    // non-single ordering key.
    let [key] = spec.order_key_li.as_slice() else {
      return Err(Error::WindowRangeOrderBy);
    };
    (
      range_value_li(row_li, index_li, key.col, ctx, &mut step)?,
      key.dir,
      key.null_order,
    )
  } else {
    (Vec::new(), SortDir::Asc, NullOrder::Default)
  };
  let part = PartitionView {
    row_li,
    index_li,
    layout: &layout,
    order_value_li: &order_value_li,
    dir,
    null_order,
    row_cnt,
  };
  let frame_li = frame_li(&frame, &part, ctx, &mut step)?;
  let frame_view = FrameView {
    part: &part,
    frame: &frame,
  };
  let mut scan = FrameScan {
    view: frame_view,
    step: &mut step,
  };
  let sliding = frame.exclusion == FrameExclusion::NoOthers && monotone(&frame_li);
  let mut slide_state: Option<AggState> = None;
  let mut slide = SlideRange { start: 0, end: 0 };
  let mut min_deque: VecDeque<usize> = VecDeque::new();
  let mut max_deque: VecDeque<usize> = VecDeque::new();
  let filter = spec.filter.as_ref();
  for (position, range) in frame_li.iter().copied().enumerate() {
    scan.tick(ctx)?;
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
      } => offset
        .checked_neg()
        .and_then(|signed| shifted_position(position, signed))
        .and_then(|target| index_li.get(target))
        .and_then(|index| row_li.get(*index))
        .and_then(|row| row.get(*arg))
        .cloned()
        .unwrap_or_else(|| default.clone().unwrap_or(OwnedDatum::Null)),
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
      WindowFuncSpec::FirstValue(arg) => {
        let pos = FramePos {
          start: range.0,
          end: range.1,
          position,
        };
        frame_value_from_head(&mut scan, pos, 0, arg, ctx)?
      }
      WindowFuncSpec::LastValue(arg) => {
        let pos = FramePos {
          start: range.0,
          end: range.1,
          position,
        };
        frame_value_from_tail(&mut scan, pos, arg, ctx)?
      }
      WindowFuncSpec::NthValue { arg, offset } => {
        let (start, end) = range;
        let row = index_li
          .get(position)
          .and_then(|index| row_li.get(*index))
          .ok_or(Error::Invalid("nth_value current row is out of range"))?;
        let offset_value = offset.eval_in(row, ctx)?;
        if offset_value.is_null() {
          OwnedDatum::Null
        } else {
          let nth = datum_to_i64(&offset_value)
            .ok_or(Error::Invalid("nth_value offset is not an integer"))?;
          if nth <= 0 {
            return Err(Error::Diag(Box::new(SqlDiag::new(
              "22016",
              "argument of nth_value must be greater than zero",
            ))));
          }
          let skip = usize::try_from(nth - 1).unwrap_or(usize::MAX);
          let pos = FramePos {
            start,
            end,
            position,
          };
          frame_value_from_head(&mut scan, pos, skip, arg, ctx)?
        }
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
              slide_extreme(
                &mut scan,
                deque,
                ExtremeSlide {
                  start,
                  end,
                  func: *func,
                  slide_end: &mut slide.end,
                },
                SlideFrame {
                  part: &part,
                  filter,
                  ctx,
                },
                |pos| Ok(cell_value(&part, pos, *col)),
              )?
            }
            _ => {
              let state = slide_state.get_or_insert_with(|| AggState::new(*func));
              if !state.is_removable() {
                scan_aggregate(
                  &mut scan,
                  ScanArgs {
                    pos: FramePos {
                      start,
                      end,
                      position,
                    },
                    filter,
                    out_ty,
                  },
                  *func,
                  *col,
                  ctx,
                )?
              } else {
                slide_removable(
                  &mut scan,
                  state,
                  &mut slide,
                  start..end,
                  SlideFrame {
                    part: &part,
                    filter,
                    ctx,
                  },
                  |pos| Ok(cell_value(&part, pos, *col)),
                )?;
                finalize_window_agg(state, *func, out_ty, ctx)?
              }
            }
          }
        } else {
          scan_aggregate(
            &mut scan,
            ScanArgs {
              pos: FramePos {
                start,
                end,
                position,
              },
              filter,
              out_ty,
            },
            *func,
            *col,
            ctx,
          )?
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
              slide_extreme(
                &mut scan,
                deque,
                ExtremeSlide {
                  start,
                  end,
                  func: *func,
                  slide_end: &mut slide.end,
                },
                SlideFrame {
                  part: &part,
                  filter,
                  ctx,
                },
                |pos| eval_expr_at(&part, pos, expr.as_ref(), ctx),
              )?
            }
            _ => {
              let state = slide_state.get_or_insert_with(|| AggState::new(*func));
              if !state.is_removable() {
                scan_aggregate_expr(
                  &mut scan,
                  ScanArgs {
                    pos: FramePos {
                      start,
                      end,
                      position,
                    },
                    filter,
                    out_ty,
                  },
                  *func,
                  expr.as_ref(),
                  ctx,
                )?
              } else {
                slide_removable(
                  &mut scan,
                  state,
                  &mut slide,
                  start..end,
                  SlideFrame {
                    part: &part,
                    filter,
                    ctx,
                  },
                  |pos| eval_expr_at(&part, pos, expr.as_ref(), ctx),
                )?;
                finalize_window_agg(state, *func, out_ty, ctx)?
              }
            }
          }
        } else {
          scan_aggregate_expr(
            &mut scan,
            ScanArgs {
              pos: FramePos {
                start,
                end,
                position,
              },
              filter,
              out_ty,
            },
            *func,
            expr.as_ref(),
            ctx,
          )?
        }
      }
      WindowFuncSpec::AggregatePairExpr(func, first, second) => {
        let (start, end) = range;
        scan_aggregate_pair_expr(
          &mut scan,
          ScanArgs {
            pos: FramePos {
              start,
              end,
              position,
            },
            filter,
            out_ty,
          },
          *func,
          (first, second),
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
