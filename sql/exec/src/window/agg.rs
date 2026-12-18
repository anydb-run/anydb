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
#[derive(Clone, Copy)]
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

/// Evaluates a `FILTER` predicate at one partition position.
fn row_passes<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  filter: Option<&Predicate>,
  part: &PartitionView<'_>,
  position: usize,
  ctx: &ExecContext<D, P, B>,
) -> Result<bool> {
  let Some(filter) = filter else {
    return Ok(true);
  };
  let Some(row) = part
    .index_li
    .get(position)
    .and_then(|index| part.row_li.get(*index))
  else {
    return Ok(false);
  };
  filter.matches_in(row, ctx)
}

/// Evaluates a window value function argument at one partition position.
fn frame_arg_at<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  part: &PartitionView<'_>,
  position: usize,
  arg: &ScalarExpr,
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  let Some(row) = part
    .index_li
    .get(position)
    .and_then(|index| part.row_li.get(*index))
  else {
    return Ok(OwnedDatum::Null);
  };
  arg.eval_in(row, ctx)
}

/// Finalizes a window aggregate against the declared output type.
fn finalize_window_agg<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  state: &AggState,
  func: AggFunc,
  out_ty: Option<SqlType>,
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  match out_ty {
    Some(ty) => state.finalize_typed(func, ty, &[], None, ctx),
    None => state.finalize(func, &[], ctx),
  }
}

/// Sliding frame window boundaries shared by removable aggregates.
struct SlideRange {
  start: usize,
  end: usize,
}

/// Shared partitioned row context for sliding window scans.
struct SlideFrame<'a, D: SqlDialect, P: SysViewHostSpi, B: KvClient> {
  part: &'a PartitionView<'a>,
  filter: Option<&'a Predicate>,
  ctx: &'a ExecContext<D, P, B>,
}

impl<D: SqlDialect, P: SysViewHostSpi, B: KvClient> SlideFrame<'_, D, P, B> {
  fn passes(&self, scan: &mut FrameScan<'_, '_>, position: usize) -> Result<bool> {
    scan.tick(self.ctx)?;
    row_passes(self.filter, self.part, position, self.ctx)
  }

  fn tick(&self, scan: &mut FrameScan<'_, '_>) -> Result<()> {
    scan.tick(self.ctx)
  }
}

/// One monotonic extreme scan over a sliding frame.
struct ExtremeSlide<'a> {
  start: usize,
  end: usize,
  func: AggFunc,
  slide_end: &'a mut usize,
}

/// Advances a monotonic min/max deque over one sliding frame, honoring FILTER
/// and NULL inputs through a shared value reader.
fn slide_extreme<D: SqlDialect, P: SysViewHostSpi, B: KvClient, F>(
  scan: &mut FrameScan<'_, '_>,
  deque: &mut VecDeque<usize>,
  slide: ExtremeSlide<'_>,
  frame: SlideFrame<'_, D, P, B>,
  mut value_at: F,
) -> Result<OwnedDatum>
where
  F: FnMut(usize) -> Result<Option<OwnedDatum>>,
{
  let ExtremeSlide {
    start,
    end,
    func,
    slide_end,
  } = slide;
  while *slide_end < end {
    if !frame.passes(scan, *slide_end)? {
      *slide_end += 1;
      continue;
    }
    let Some(value) = value_at(*slide_end)?.filter(|value| !value.is_null()) else {
      *slide_end += 1;
      continue;
    };
    while let Some(&back) = deque.back() {
      frame.tick(scan)?;
      let back_value = value_at(back)?;
      let worse = match back_value.as_ref().filter(|value| !value.is_null()) {
        Some(back_value) => {
          let order = cmp_datum(back_value, &value);
          if func == AggFunc::Min {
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
    deque.push_back(*slide_end);
    *slide_end += 1;
  }
  while deque.front().is_some_and(|front| *front < start) {
    frame.tick(scan)?;
    deque.pop_front();
  }
  match deque.front().copied() {
    Some(front) => Ok(value_at(front)?.unwrap_or(OwnedDatum::Null)),
    None => Ok(OwnedDatum::Null),
  }
}

/// Advances one removable aggregate state over a sliding frame, honoring
/// FILTER and a shared value reader.
fn slide_removable<D: SqlDialect, P: SysViewHostSpi, B: KvClient, F>(
  scan: &mut FrameScan<'_, '_>,
  state: &mut AggState,
  slide: &mut SlideRange,
  range: Range<usize>,
  frame: SlideFrame<'_, D, P, B>,
  mut value_at: F,
) -> Result<()>
where
  F: FnMut(usize) -> Result<Option<OwnedDatum>>,
{
  let Range { start, end } = range;
  if start > slide.end {
    // A gap between frames: the state covered nothing that the new frame
    // needs, so reset instead of withdrawing unseen rows.
    while slide.start < slide.end {
      if frame.passes(scan, slide.start)? {
        let value = value_at(slide.start)?;
        state.unfeed(value.as_ref())?;
      }
      slide.start += 1;
    }
    slide.start = start;
    slide.end = start;
  } else {
    while slide.start < start {
      if frame.passes(scan, slide.start)? {
        let value = value_at(slide.start)?;
        state.unfeed(value.as_ref())?;
      }
      slide.start += 1;
    }
  }
  while slide.end < end {
    if frame.passes(scan, slide.end)? {
      let value = value_at(slide.end)?;
      state.feed(value.as_ref())?;
    }
    slide.end += 1;
  }
  Ok(())
}

fn scan_aggregate<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  scan: &mut FrameScan<'_, '_>,
  args: ScanArgs<'_>,
  func: AggFunc,
  col: usize,
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  let ScanArgs {
    pos,
    filter,
    out_ty,
  } = args;
  let FramePos {
    start,
    end,
    position,
  } = pos;
  let frame_view = scan.view;
  let part = frame_view.part;
  let mut state = AggState::new(func);
  for offset in start..end {
    scan.tick(ctx)?;
    if excluded(offset, position, frame_view.frame, part.layout) {
      continue;
    }
    if !row_passes(filter, part, offset, ctx)? {
      continue;
    }
    let value = cell_value(part, offset, col);
    state.feed(value.as_ref())?;
  }
  finalize_window_agg(&state, func, out_ty, ctx)
}

#[derive(Clone, Copy)]
struct FramePos {
  start: usize,
  end: usize,
  position: usize,
}

/// Frame position plus shared window aggregate options.
#[derive(Clone, Copy)]
struct ScanArgs<'a> {
  pos: FramePos,
  filter: Option<&'a Predicate>,
  out_ty: Option<SqlType>,
}

fn scan_aggregate_expr<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  scan: &mut FrameScan<'_, '_>,
  args: ScanArgs<'_>,
  func: AggFunc,
  expr: Option<&ScalarExpr>,
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  let ScanArgs {
    pos,
    filter,
    out_ty,
  } = args;
  let FramePos {
    start,
    end,
    position,
  } = pos;
  let frame_view = scan.view;
  let part = frame_view.part;
  let mut state = AggState::new(func);
  for offset in start..end {
    scan.tick(ctx)?;
    if excluded(offset, position, frame_view.frame, part.layout) {
      continue;
    }
    if !row_passes(filter, part, offset, ctx)? {
      continue;
    }
    let value = match expr {
      Some(expr) => {
        let row_index = part.index_li.get(offset).copied().unwrap_or_default();
        match part.row_li.get(row_index) {
          Some(row) => Some(expr.eval_in(row, ctx)?),
          None => None,
        }
      }
      None => None,
    };
    state.feed(value.as_ref())?;
  }
  finalize_window_agg(&state, func, out_ty, ctx)
}
