use core::{mem::size_of, slice::from_ref};

use anydb_base::SqlDiag;

use crate::{operator::effective_work_mem, scan::datum_to_i64};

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

/// Flat CSR partition groups eliminating per-partition `Vec<usize>` heap allocations.
struct PartitionGroups {
  offsets: Vec<usize>,
  indices: Vec<usize>,
}

/// Inline small key buffer (`<= 32` bytes stays stack/map-inline without heap alloc).
type PartitionKey = SmallVec<[u8; 32]>;

/// Estimated heap bytes of one partition-key map entry.
fn window_key_byte(key_len: usize) -> usize {
  key_len
    .saturating_add(size_of::<PartitionKey>())
    .saturating_add(32)
}

/// Bytes added when one computed value is retained.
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

/// Columnar window output state drained page-by-page without `Vec<DataRow>`.
struct WindowOut {
  batch: WindowBatch,
  order_map: Vec<usize>,
  computed_cols: Vec<Vec<OwnedDatum>>,
  cursor: usize,
}

impl WindowOut {
  fn next_page(&mut self, out_ty: &[SqlType]) -> Result<Option<DataChunk>> {
    if self.cursor >= self.order_map.len() {
      return Ok(None);
    }
    let end = self
      .cursor
      .saturating_add(DEFAULT_CHUNK_ROW_CNT)
      .min(self.order_map.len());
    let chunk = self.batch.emit_page(
      &self.order_map[self.cursor..end],
      &self.computed_cols,
      out_ty,
    )?;
    self.cursor = end;
    Ok(Some(chunk))
  }
}

/// Window evaluation over materialized columnar batches or hash-partitioned spilled partitions.
pub struct WindowExec<B: KvStore> {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec<B>>,
  spec_li: Vec<WindowSpec>,
  input_col_len: usize,
  spill: Option<SpillManager<HioSpillDevice>>,
  work_mem: usize,
  spilling: bool,
  spill_state: Option<Box<WindowSpillState>>,
  initialized: bool,
  output: Option<WindowOut>,
}

impl<B: KvStore> WindowExec<B> {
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
      output: None,
    }
  }

  /// Uses a caller-provided device for hash-partitioned window evaluation.
  pub fn with_spill(mut self, spill: SpillManager<HioSpillDevice>) -> Self {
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
    batch: WindowBatch,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<WindowOut> {
    let budget = effective_work_mem(self.work_mem, ctx);
    let sort_base_byte = batch.byte();
    let mut mem = EvalMem::new(sort_base_byte, budget)?;
    let _mem_guard = ctx.reserve_mem(sort_base_byte)?;
    let row_cnt = batch.row_len();
    mem.charge(window_vec_byte(row_cnt, size_of::<(u32, u32)>()))?;
    let mut order_map: Vec<usize> = if self.spec_li.is_empty() {
      let order_cost = window_vec_byte(row_cnt, size_of::<usize>());
      mem.charge(order_cost)?;
      (0..row_cnt).collect()
    } else {
      Vec::new()
    };
    let mut first_order: Option<Vec<usize>> = None;
    let actual_input_cols = self.input.schema().len();
    let keep_computed_li: Vec<bool> = (0..self.spec_li.len())
      .map(|spec_idx| actual_input_cols.saturating_add(spec_idx) < self.out_ty.len())
      .collect();
    let mut computed_cols: Vec<Vec<OwnedDatum>> = Vec::with_capacity(self.spec_li.len());
    let mut key_buf = PartitionKey::new();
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
      let (mut partitions, map_byte) =
        partition_li(&batch, &spec.partition_col_li, &mut key_buf, &mut mem, ctx)?;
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
      for win in partitions.offsets.windows(2) {
        ctx.checkpoint().await?;
        let index_li = &mut partitions.indices[win[0]..win[1]];
        let mut cmp =
          |left: &usize, right: &usize| batch.cmp_rows(*left, *right, &spec.order_key_li);
        match try_sort_by(
          index_li,
          &mut cmp,
          || ctx.checkpoint_sync(),
          Some((mem.used, budget)),
        ) {
          Err(Error::WorkMemExceeded) => {
            try_sort_by_in_place(index_li, &mut cmp, || ctx.checkpoint_sync())?
          }
          outcome => outcome?,
        }
        let out_ty = self.out_ty.get(self.input_col_len + spec_index).copied();
        evaluate_partition(
          &batch,
          index_li,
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
          order.extend_from_slice(index_li);
        }
      }
      mem.release(window_vec_byte(
        partitions.indices.len(),
        size_of::<usize>(),
      ));
      mem.release(window_vec_byte(
        partitions.offsets.len(),
        size_of::<usize>(),
      ));
      if keep_computed_li.get(spec_index).copied().unwrap_or(false) {
        for (index, value) in value_li.iter().enumerate() {
          ctx.tick(index)?;
          mem.charge(value_work_mem_byte(value))?;
        }
        computed_cols.push(value_li);
      } else {
        mem.release(value_cost);
      }
      mem.release(layout_cost);
    }
    if let Some(order) = first_order {
      order_map = order;
    }
    Ok(WindowOut {
      batch,
      order_map,
      computed_cols,
      cursor: 0,
    })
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
      let batch = collect_window_chunks(&mut self.input, ctx, budget).await?;
      self.output = Some(self.eval_batch(batch, ctx).await?);
      self.initialized = true;
      return Ok(());
    }
    let Some(part_col_li) = shared_part else {
      return Err(Error::WorkMemExceeded);
    };
    let mut chunk_li = Vec::new();
    let mut sort_base_byte = 0usize;
    let mut mem_guard = ctx.reserve_mem(0)?;
    while let Some(chunk) = Box::pin(self.input.next_chunk(ctx)).await? {
      ctx.checkpoint().await?;
      if chunk.is_empty() {
        continue;
      }
      let chunk_byte = chunk.byte_len().saturating_add(size_of::<DataChunk>());
      let next_byte = sort_base_byte.saturating_add(chunk_byte);
      if next_byte > budget
        || ctx.mem_pressure().should_spill()
        || mem_guard.grow(chunk_byte).is_err()
      {
        drop(mem_guard);
        let input_ty = self.input.schema().to_vec();
        chunk_li.push(chunk);
        return self.start_spill(input_ty, part_col_li, chunk_li, ctx).await;
      }
      sort_base_byte = next_byte;
      chunk_li.push(chunk);
    }
    drop(mem_guard);
    let batch = WindowBatch::from_chunks(chunk_li)?;
    self.output = Some(self.eval_batch(batch, ctx).await?);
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
    self.output = None;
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
    let Some(out) = self.output.as_mut() else {
      return Ok(None);
    };
    let page = out.next_page(&self.out_ty)?;
    if page.is_none() {
      self.output = None;
    }
    Ok(page)
  }
}

impl<B: KvStore> ExecutorMeta for WindowExec<B> {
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

fn partition_li<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  batch: &WindowBatch,
  partition_col_li: &[usize],
  key_buf: &mut PartitionKey,
  mem: &mut EvalMem,
  ctx: &ExecContext<D, P, B>,
) -> Result<(PartitionGroups, usize)> {
  let row_cnt = batch.row_len();
  if partition_col_li.is_empty() {
    let idx_cost = window_vec_byte(row_cnt, size_of::<usize>());
    let off_cost = window_vec_byte(2, size_of::<usize>());
    mem.charge(idx_cost.saturating_add(off_cost))?;
    let mut indices = Vec::with_capacity(row_cnt);
    for index in 0..row_cnt {
      ctx.tick(index)?;
      indices.push(index);
    }
    return Ok((
      PartitionGroups {
        offsets: vec![0, row_cnt],
        indices,
      },
      0,
    ));
  }
  let mut map: HashMap<PartitionKey, usize> = HashMap::default();
  let mut counts: Vec<usize> = Vec::new();
  let mut part_of_row: Vec<usize> = Vec::with_capacity(row_cnt);
  let mut col_buf: Vec<Datum<'_>> = Vec::new();
  let mut map_byte = 0usize;
  for index in 0..row_cnt {
    ctx.tick(index)?;
    batch.datum_li_into(index, &mut col_buf)?;
    encode_eq_key_col_li(&col_buf, partition_col_li, key_buf)?;
    let slot = match map.get(key_buf.as_slice()) {
      Some(&slot) => slot,
      None => {
        let slot = counts.len();
        let key_cost = window_key_byte(key_buf.len());
        mem.charge(key_cost)?;
        map_byte = map_byte.saturating_add(key_cost);
        map.insert(key_buf.clone(), slot);
        counts.push(0);
        slot
      }
    };
    counts[slot] += 1;
    part_of_row.push(slot);
  }
  let part_cnt = counts.len();
  let csr_cost = window_vec_byte(row_cnt, size_of::<usize>()).saturating_add(window_vec_byte(
    part_cnt.saturating_add(1),
    size_of::<usize>(),
  ));
  mem.charge(csr_cost)?;
  let mut offsets = Vec::with_capacity(part_cnt.saturating_add(1));
  let mut total = 0usize;
  offsets.push(0);
  for &count in &counts {
    total = total.saturating_add(count);
    offsets.push(total);
  }
  let mut write_pos = offsets[..part_cnt].to_vec();
  let mut indices = vec![0usize; row_cnt];
  for (row_idx, &slot) in part_of_row.iter().enumerate() {
    let pos = write_pos[slot];
    indices[pos] = row_idx;
    write_pos[slot] = pos.saturating_add(1);
  }
  Ok((PartitionGroups { offsets, indices }, map_byte))
}

struct PartitionOut<'a> {
  out_ty: Option<SqlType>,
  value_li: &'a mut [OwnedDatum],
}

struct WindowSlideState {
  min_deque: VecDeque<(usize, OwnedDatum)>,
  max_deque: VecDeque<(usize, OwnedDatum)>,
  state: Option<AggState>,
  range: SlideRange,
}

impl WindowSlideState {
  fn new() -> Self {
    Self {
      min_deque: VecDeque::new(),
      max_deque: VecDeque::new(),
      state: None,
      range: SlideRange { start: 0, end: 0 },
    }
  }
}

fn eval_window_aggregate<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  scan: &mut FrameScan<'_, '_>,
  slide: &mut WindowSlideState,
  args: ScanArgs<'_>,
  func: AggFunc,
  source: WindowAggSource<'_>,
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  let frame_view = scan.view;
  let part = frame_view.part;
  let frame = frame_view.frame;
  let sliding = frame.exclusion == FrameExclusion::NoOthers && frame_view.sliding;
  let filter = frame_view.filter;
  let FramePos { start, end, .. } = args.pos;
  if sliding {
    match func {
      AggFunc::Min | AggFunc::Max => {
        let deque = if func == AggFunc::Min {
          &mut slide.min_deque
        } else {
          &mut slide.max_deque
        };
        slide_extreme(
          scan,
          deque,
          ExtremeSlide {
            start,
            end,
            func,
            slide_end: &mut slide.range.end,
          },
          SlideFrame { part, filter, ctx },
          |pos, scratch| eval_agg_source_at(part, pos, source, scratch, ctx),
        )
      }
      _ => {
        let state = slide.state.get_or_insert_with(|| AggState::new(func));
        if !state.is_removable() {
          scan_window_aggregate(scan, args, func, source, ctx)
        } else {
          slide_removable(
            scan,
            state,
            &mut slide.range,
            start..end,
            SlideFrame { part, filter, ctx },
            |pos, scratch| eval_agg_source_at(part, pos, source, scratch, ctx),
          )?;
          finalize_window_agg(state, func, args.out_ty, ctx)
        }
      }
    }
  } else {
    scan_window_aggregate(scan, args, func, source, ctx)
  }
}

fn evaluate_partition<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  batch: &WindowBatch,
  index_li: &[usize],
  spec: &WindowSpec,
  frame: FrameSpec,
  out: PartitionOut<'_>,
  ctx: &ExecContext<D, P, B>,
) -> Result<()> {
  let PartitionOut { out_ty, value_li } = out;
  let row_cnt = index_li.len();
  let mut step = StepCounter::new();
  let layout = peer_layout(batch, index_li, &spec.order_key_li, ctx, &mut step)?;
  let (order_value_li, dir, null_order) = if frame.has_range_offset() {
    let [key] = spec.order_key_li.as_slice() else {
      return Err(Error::WindowRangeOrderBy);
    };
    (
      range_value_li(batch, index_li, key.col, ctx, &mut step)?,
      key.dir,
      key.null_order,
    )
  } else {
    (Vec::new(), SortDir::Asc, NullOrder::Default)
  };
  let part = PartitionView {
    batch,
    index_li,
    layout: &layout,
    order_value_li: &order_value_li,
    dir,
    null_order,
    row_cnt,
  };
  let frame_li = frame_li(&frame, &part, ctx, &mut step)?;
  let sliding = frame.exclusion == FrameExclusion::NoOthers && monotone(&frame_li);
  let filter = spec.filter.as_ref();
  let frame_view = FrameView {
    part: &part,
    frame: &frame,
    filter,
    sliding,
  };
  let mut scan = FrameScan {
    view: frame_view,
    step: &mut step,
  };
  let mut slide = WindowSlideState::new();
  let mut scratch = WindowEvalBuf::new();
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
        .and_then(|&row| batch.owned(row, *arg))
        .unwrap_or_else(|| default.clone().unwrap_or(OwnedDatum::Null)),
      WindowFuncSpec::Lead {
        arg,
        offset,
        default,
      } => match shifted_position(position, *offset) {
        Some(target) => index_li
          .get(target)
          .and_then(|&row| batch.owned(row, *arg))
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
        frame_value_from_head(&mut scan, pos, 0, arg, &mut scratch, ctx)?
      }
      WindowFuncSpec::LastValue(arg) => {
        let pos = FramePos {
          start: range.0,
          end: range.1,
          position,
        };
        frame_value_from_tail(&mut scan, pos, arg, &mut scratch, ctx)?
      }
      WindowFuncSpec::NthValue { arg, offset } => {
        let (start, end) = range;
        let &row = index_li
          .get(position)
          .ok_or(Error::Invalid("nth_value current row is out of range"))?;
        let offset_value = batch.eval_expr(row, offset, &mut scratch, ctx)?;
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
          let skip = usize::try_from(nth - 1)
            .map_err(|_| Error::Invalid("nth_value offset exceeds usize"))?;
          let pos = FramePos {
            start,
            end,
            position,
          };
          frame_value_from_head(&mut scan, pos, skip, arg, &mut scratch, ctx)?
        }
      }
      WindowFuncSpec::Aggregate(func, col) => eval_window_aggregate(
        &mut scan,
        &mut slide,
        ScanArgs {
          pos: FramePos {
            start: range.0,
            end: range.1,
            position,
          },
          filter,
          out_ty,
        },
        *func,
        WindowAggSource::Col(*col),
        ctx,
      )?,
      WindowFuncSpec::AggregateExpr(func, expr) => eval_window_aggregate(
        &mut scan,
        &mut slide,
        ScanArgs {
          pos: FramePos {
            start: range.0,
            end: range.1,
            position,
          },
          filter,
          out_ty,
        },
        *func,
        WindowAggSource::Expr(expr.as_ref()),
        ctx,
      )?,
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
    let slot = index_li
      .get(position)
      .copied()
      .ok_or(Error::Invalid("window row index is out of range"))?;
    let cell = value_li
      .get_mut(slot)
      .ok_or(Error::Invalid("window slot is out of range"))?;
    *cell = value;
  }
  Ok(())
}
