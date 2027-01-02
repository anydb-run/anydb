fn scan_aggregate_pair_expr<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  scan: &mut FrameScan<'_, '_>,
  args: ScanArgs<'_>,
  func: AggFunc,
  pair: (&ScalarExpr, &ScalarExpr),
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
  let (first, second) = pair;
  let frame_view = scan.view;
  let part = frame_view.part;
  let mut state = AggState::new(func);
  let mut scratch = WindowEvalBuf::new();
  for offset in start..end {
    scan.tick(ctx)?;
    if excluded(offset, position, frame_view.frame, part.layout) {
      continue;
    }
    if !row_passes(filter, part, offset, &mut scratch, ctx)? {
      continue;
    }
    let Some(&row_idx) = part.index_li.get(offset) else {
      continue;
    };
    let first_val = part.batch.eval_expr(row_idx, first, &mut scratch, ctx)?;
    let second_val = part.batch.eval_expr(row_idx, second, &mut scratch, ctx)?;
    match func {
      AggFunc::JsonbObjectAgg | AggFunc::JsonObjectAgg => {
        if first_val.is_null() {
          return Err(Error::NullValueNotAllowed("field name must not be null"));
        }
        state.feed_pair(datum_text(&first_val), second_val);
      }
      AggFunc::StringAgg => {
        let delim = (!second_val.is_null()).then(|| datum_text(&second_val));
        state.feed_string(Some(&first_val), &[], delim);
      }
      _ => state.feed(Some(&first_val))?,
    }
  }
  finalize_window_agg(&state, func, out_ty, ctx)
}

/// Returns the value at one non-excluded frame offset from the frame head.
fn frame_value_from_head<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  scan: &mut FrameScan<'_, '_>,
  pos: FramePos,
  skip: usize,
  arg: &ScalarExpr,
  scratch: &mut WindowEvalBuf<'_>,
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  let FramePos {
    start,
    end,
    position,
  } = pos;
  let frame_view = scan.view;
  let part = frame_view.part;
  let mut seen = 0usize;
  for offset in start..end {
    scan.tick(ctx)?;
    if excluded(offset, position, frame_view.frame, part.layout) {
      continue;
    }
    if seen == skip {
      return frame_arg_at(part, offset, arg, scratch, ctx);
    }
    seen += 1;
  }
  Ok(OwnedDatum::Null)
}

/// Returns the last non-excluded frame value.
fn frame_value_from_tail<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  scan: &mut FrameScan<'_, '_>,
  pos: FramePos,
  arg: &ScalarExpr,
  scratch: &mut WindowEvalBuf<'_>,
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  let FramePos {
    start,
    end,
    position,
  } = pos;
  let frame_view = scan.view;
  let part = frame_view.part;
  for offset in (start..end).rev() {
    scan.tick(ctx)?;
    if excluded(offset, position, frame_view.frame, part.layout) {
      continue;
    }
    return frame_arg_at(part, offset, arg, scratch, ctx);
  }
  Ok(OwnedDatum::Null)
}

fn peer_layout<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  batch: &WindowBatch,
  index_li: &[usize],
  key_li: &[SortKeySpec],
  ctx: &ExecContext<D, P, B>,
  step: &mut StepCounter,
) -> Result<PeerLayout> {
  let row_cnt = index_li.len();
  let mut start_li = vec![0usize; row_cnt];
  let mut end_li = vec![0usize; row_cnt];
  let mut group_id_li = vec![0usize; row_cnt];
  if row_cnt == 0 {
    return Ok(PeerLayout {
      start_li,
      end_li,
      group_id_li,
      group_cnt: 0,
    });
  }
  let mut group_start = 0usize;
  let mut group_id = 0usize;
  for position in 1..row_cnt {
    ctx.tick(step.next())?;
    let previous = index_li[position - 1];
    let current = index_li[position];
    if batch.cmp_rows(previous, current, key_li) != Ordering::Equal {
      for slot in start_li.iter_mut().take(position).skip(group_start) {
        *slot = group_start;
      }
      for slot in end_li.iter_mut().take(position).skip(group_start) {
        *slot = position;
      }
      group_start = position;
      group_id += 1;
    }
    group_id_li[position] = group_id;
  }
  for slot in start_li.iter_mut().skip(group_start) {
    *slot = group_start;
  }
  for slot in end_li.iter_mut().skip(group_start) {
    *slot = row_cnt;
  }
  Ok(PeerLayout {
    start_li,
    end_li,
    group_id_li,
    group_cnt: group_id + 1,
  })
}

/// Materializes the single validated ordering column of a `RANGE` offset frame.
fn range_value_li<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  batch: &WindowBatch,
  index_li: &[usize],
  col: usize,
  ctx: &ExecContext<D, P, B>,
  step: &mut StepCounter,
) -> Result<Vec<OwnedDatum>> {
  let mut out = Vec::with_capacity(index_li.len());
  for index in index_li.iter().copied() {
    ctx.tick(step.next())?;
    let value = batch
      .owned(index, col)
      .ok_or(Error::Invalid("RANGE ordering column is out of range"))?;
    out.push(value);
  }
  Ok(out)
}

fn frame_li<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  frame: &FrameSpec,
  part: &PartitionView<'_>,
  ctx: &ExecContext<D, P, B>,
  step: &mut StepCounter,
) -> Result<Vec<(usize, usize)>> {
  let mut out = Vec::with_capacity(part.row_cnt);
  for position in 0..part.row_cnt {
    ctx.tick(step.next())?;
    out.push(frame_range(position, frame, part)?);
  }
  Ok(out)
}

fn frame_range(
  position: usize,
  frame: &FrameSpec,
  part: &PartitionView<'_>,
) -> Result<(usize, usize)> {
  let start = match frame.unit {
    FrameUnit::Rows => bound_row_position(frame.start, position, part.row_cnt, false),
    FrameUnit::Range => bound_range_position(frame.start, position, part, false)?,
    FrameUnit::Groups => bound_group_position(frame.start, position, part.layout, false),
  };
  let end_bound = frame.end.unwrap_or(FrameBound::CurrentRow);
  let end = match frame.unit {
    FrameUnit::Rows => bound_row_position(end_bound, position, part.row_cnt, true),
    FrameUnit::Range => bound_range_position(end_bound, position, part, true)?,
    FrameUnit::Groups => bound_group_position(end_bound, position, part.layout, true),
  };
  let start = start.clamp(0, part.row_cnt as i64) as usize;
  let end = end.clamp(0, part.row_cnt as i64) as usize;
  Ok(if end < start {
    (start, start)
  } else {
    (start, end)
  })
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
  let current_group = layout.group_id_li[position] as i64;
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
) -> Result<i64> {
  match bound {
    FrameBound::UnboundedPreceding => Ok(0),
    FrameBound::UnboundedFollowing => Ok(part.row_cnt as i64),
    FrameBound::CurrentRow => Ok(range_peer_position(position, part, is_end)),
    FrameBound::Preceding(offset) | FrameBound::Following(offset) => {
      let current = match part.order_value_li.get(position) {
        Some(value) => value,
        None => return Err(Error::WindowRangeOrderBy),
      };
      if current.is_null()
        || matches!(current, OwnedDatum::Float4(v) if v.is_nan())
        || matches!(current, OwnedDatum::Float8(v) if v.is_nan())
      {
        return Ok(range_peer_position(position, part, is_end));
      }
      let forward = matches!(bound, FrameBound::Following(_));
      let sign = if forward != (part.dir == SortDir::Desc) {
        1
      } else {
        -1
      };
      let delta = offset.saturating_mul(sign);
      let (seg_start, seg_end) = non_null_bounds(part);
      let target = match offset_datum(current, delta)? {
        OffsetOutcome::Value(target) => target,
        OffsetOutcome::Below => {
          return Ok(overflow_position(
            OverflowSide::Below,
            part,
            seg_start,
            seg_end,
          ));
        }
        OffsetOutcome::Above => {
          return Ok(overflow_position(
            OverflowSide::Above,
            part,
            seg_start,
            seg_end,
          ));
        }
      };
      // `RANGE` frames compare values in the ordering domain, so the boundary
      // is a binary search over the in-range `ORDER BY` values. Search only the
      // non-NULL segment so a `NULLS FIRST`/`NULLS LAST` tail never joins the
      // frame of a non-NULL row.
      let segment = &part.order_value_li[seg_start..seg_end];
      let found = if is_end {
        segment.partition_point(|value| cmp_order(value, &target, part) != Ordering::Greater)
      } else {
        segment.partition_point(|value| cmp_order(value, &target, part) == Ordering::Less)
      };
      Ok((seg_start + found) as i64)
    }
  }
}

/// The raw arithmetic direction in which a `RANGE` offset overflowed.
#[derive(Clone, Copy)]
enum OverflowSide {
  /// The offset moved below the smallest value of the ordering type.
  Below,
  /// The offset moved above the largest value of the ordering type.
  Above,
}

/// Returns the `[start, end)` bounds of the contiguous non-NULL segment.
///
/// A sorted partition places every `NULL` value on one side, so the non-NULL
/// rows form a single contiguous run.
fn non_null_bounds(part: &PartitionView<'_>) -> (usize, usize) {
  if part
    .order_value_li
    .first()
    .is_none_or(|value| !value.is_null())
  {
    let end = part
      .order_value_li
      .partition_point(|value| !value.is_null());
    (0, end)
  } else {
    let start = part.order_value_li.partition_point(|value| value.is_null());
    (start, part.row_cnt)
  }
}

/// Maps an offset overflow to the non-NULL segment edge in ordering order.
///
/// The raw arithmetic overflows below or above the type's range, which maps to
/// the head or the tail of the ordering domain depending on the sort direction:
/// a descending sort reverses an overflow that lands before the non-NULL head
/// (`Above`) or after the non-NULL tail (`Below`).
fn overflow_position(
  side: OverflowSide,
  part: &PartitionView<'_>,
  seg_start: usize,
  seg_end: usize,
) -> i64 {
  let before = match (side, part.dir) {
    (OverflowSide::Below, SortDir::Desc)
    | (OverflowSide::Above, SortDir::Asc | SortDir::Default) => false,
    (OverflowSide::Above, SortDir::Desc)
    | (OverflowSide::Below, SortDir::Asc | SortDir::Default) => true,
  };
  if before {
    seg_start as i64
  } else {
    seg_end as i64
  }
}

/// Peer-group boundary of one position.
fn range_peer_position(position: usize, part: &PartitionView<'_>, is_end: bool) -> i64 {
  if is_end {
    part.layout.end_li[position] as i64
  } else {
    part.layout.start_li[position] as i64
  }
}

/// Result of adding a `RANGE` offset to one ordering value.
enum OffsetOutcome {
  /// The offset produced an in-range value.
  Value(OwnedDatum),
  /// The offset moved below the smallest value of the type.
  Below,
  /// The offset moved above the largest value of the type.
  Above,
}

/// Adds one signed offset to a `RANGE` ordering value.
///
/// Overflow is reported in the direction the boundary moved, so the caller can
/// clamp `RANGE` frames without confusing overflow with an unsupported type.
/// A type the frame cannot offset is a statement error, never an empty frame.
fn offset_datum(value: &OwnedDatum, delta: i64) -> Result<OffsetOutcome> {
  let overflow = |delta: i64| {
    if delta < 0 {
      Ok(OffsetOutcome::Below)
    } else {
      Ok(OffsetOutcome::Above)
    }
  };
  match value {
    OwnedDatum::Int1(value) => match i64::from(*value).checked_add(delta) {
      Some(sum) => match i8::try_from(sum) {
        Ok(narrow) => Ok(OffsetOutcome::Value(OwnedDatum::Int1(narrow))),
        Err(_) => overflow(delta),
      },
      None => overflow(delta),
    },
    OwnedDatum::Int2(value) => match i64::from(*value).checked_add(delta) {
      Some(sum) => match i16::try_from(sum) {
        Ok(narrow) => Ok(OffsetOutcome::Value(OwnedDatum::Int2(narrow))),
        Err(_) => overflow(delta),
      },
      None => overflow(delta),
    },
    OwnedDatum::Int4(value) => match i64::from(*value).checked_add(delta) {
      Some(sum) => match i32::try_from(sum) {
        Ok(narrow) => Ok(OffsetOutcome::Value(OwnedDatum::Int4(narrow))),
        Err(_) => overflow(delta),
      },
      None => overflow(delta),
    },
    OwnedDatum::Int8(value) => match value.checked_add(delta) {
      Some(sum) => Ok(OffsetOutcome::Value(OwnedDatum::Int8(sum))),
      None => overflow(delta),
    },
    OwnedDatum::Uint1(value) => match i128::from(*value).checked_add(i128::from(delta)) {
      Some(sum) => match u8::try_from(sum) {
        Ok(narrow) => Ok(OffsetOutcome::Value(OwnedDatum::Uint1(narrow))),
        Err(_) => overflow(delta),
      },
      None => overflow(delta),
    },
    OwnedDatum::Uint2(value) => match i128::from(*value).checked_add(i128::from(delta)) {
      Some(sum) => match u16::try_from(sum) {
        Ok(narrow) => Ok(OffsetOutcome::Value(OwnedDatum::Uint2(narrow))),
        Err(_) => overflow(delta),
      },
      None => overflow(delta),
    },
    OwnedDatum::Uint4(value) => match i128::from(*value).checked_add(i128::from(delta)) {
      Some(sum) => match u32::try_from(sum) {
        Ok(narrow) => Ok(OffsetOutcome::Value(OwnedDatum::Uint4(narrow))),
        Err(_) => overflow(delta),
      },
      None => overflow(delta),
    },
    OwnedDatum::Uint8(value) => match value.checked_add_signed(delta) {
      Some(sum) => Ok(OffsetOutcome::Value(OwnedDatum::Uint8(sum))),
      None => overflow(delta),
    },
    OwnedDatum::Int128(value) => match value.get().checked_add(i128::from(delta)) {
      Some(sum) => Ok(OffsetOutcome::Value(OwnedDatum::Int128(sum.into()))),
      None => overflow(delta),
    },
    OwnedDatum::Uint128(value) => match value.get().checked_add_signed(i128::from(delta)) {
      Some(sum) => Ok(OffsetOutcome::Value(OwnedDatum::Uint128(sum.into()))),
      None => overflow(delta),
    },
    OwnedDatum::Float4(value) => {
      if value.is_infinite() {
        return Ok(OffsetOutcome::Value(OwnedDatum::Float4(*value)));
      }
      let sum = f64::from(*value) + delta as f64;
      let narrow = sum as f32;
      if narrow.is_finite() {
        Ok(OffsetOutcome::Value(OwnedDatum::Float4(narrow)))
      } else {
        overflow(delta)
      }
    }
    OwnedDatum::Float8(value) => {
      if value.is_infinite() {
        return Ok(OffsetOutcome::Value(OwnedDatum::Float8(*value)));
      }
      let sum = *value + delta as f64;
      if sum.is_finite() {
        Ok(OffsetOutcome::Value(OwnedDatum::Float8(sum)))
      } else {
        overflow(delta)
      }
    }
    OwnedDatum::Numeric(value) => {
      let decimal = value
        .to_big_decimal()
        .ok_or(Error::Invalid("RANGE offset on a non-finite numeric"))?;
      Ok(OffsetOutcome::Value(OwnedDatum::Numeric(
        SqlDecimal::finite(decimal + BigDecimal::from(delta)),
      )))
    }
    OwnedDatum::Date(value) => match i64::from(*value).checked_add(delta) {
      Some(sum) => match i32::try_from(sum) {
        Ok(narrow) => Ok(OffsetOutcome::Value(OwnedDatum::Date(narrow))),
        Err(_) => overflow(delta),
      },
      None => overflow(delta),
    },
    OwnedDatum::Time(value) => match value.checked_add(delta) {
      Some(sum) => Ok(OffsetOutcome::Value(OwnedDatum::Time(sum))),
      None => overflow(delta),
    },
    OwnedDatum::Timestamp(value) => match value.as_microsecond().checked_add(delta) {
      Some(sum) => match Timestamp::from_microsecond(sum) {
        Ok(timestamp) => Ok(OffsetOutcome::Value(OwnedDatum::Timestamp(timestamp))),
        Err(_) => overflow(delta),
      },
      None => overflow(delta),
    },
    _ => {
      let ty = match value.sql_type() {
        Some(ty) => pg_type_display(ty),
        None => "unknown",
      };
      Err(Error::WindowRangeOrderType(ty))
    }
  }
}

fn excluded(offset: usize, position: usize, frame: &FrameSpec, layout: &PeerLayout) -> bool {
  let current_group = layout.group_id_li[position];
  let offset_group = layout.group_id_li[offset];
  match frame.exclusion {
    FrameExclusion::NoOthers => false,
    FrameExclusion::CurrentRow => offset == position,
    FrameExclusion::Group => offset_group == current_group,
    FrameExclusion::Ties => offset_group == current_group && offset != position,
  }
}

/// Whether both frame edges only move forward as the row cursor advances.
fn monotone(frame_li: &[(usize, usize)]) -> bool {
  frame_li
    .windows(2)
    .all(|pair| pair[0].0 <= pair[1].0 && pair[0].1 <= pair[1].1)
}

/// Computes the default window frame for one item.
pub fn default_frame(order_key_li: &[SortKeySpec]) -> FrameSpec {
  if order_key_li.is_empty() {
    FrameSpec::whole_partition()
  } else {
    FrameSpec::default_with_order()
  }
}

/// Canonical datum type used to offset one `RANGE` ordering type.
///
/// Several SQL types share the storage and arithmetic of one datum variant, so
/// [`offset_datum`] matches only these canonical variants. Keeping the alias
/// table here gives frame validation and offset arithmetic one shared list.
const fn range_offset_canonical(ty: SqlType) -> Option<SqlType> {
  Some(match ty {
    SqlType::Int1 => SqlType::Int1,
    SqlType::Int2 | SqlType::Year => SqlType::Int2,
    SqlType::Int4 => SqlType::Int4,
    SqlType::Int8 => SqlType::Int8,
    SqlType::Uint1 => SqlType::Uint1,
    SqlType::Uint2 => SqlType::Uint2,
    SqlType::Uint4 => SqlType::Uint4,
    SqlType::Uint8 => SqlType::Uint8,
    SqlType::Int128 => SqlType::Int128,
    SqlType::Uint128 => SqlType::Uint128,
    SqlType::Float4 | SqlType::BinaryFloat => SqlType::Float4,
    SqlType::Float8 | SqlType::BinaryDouble => SqlType::Float8,
    SqlType::Numeric => SqlType::Numeric,
    SqlType::Date => SqlType::Date,
    SqlType::Time => SqlType::Time,
    SqlType::Timestamp | SqlType::TimestampTz => SqlType::Timestamp,
    _ => return None,
  })
}

/// PostgreSQL `format_type` spelling of a rejected ordering type.
const fn pg_type_display(ty: SqlType) -> &'static str {
  match ty {
    SqlType::Bool => "boolean",
    SqlType::Char => "\"char\"",
    SqlType::Int2 => "smallint",
    SqlType::Int4 => "integer",
    SqlType::Int8 => "bigint",
    SqlType::Bpchar => "character",
    SqlType::Varchar => "character varying",
    SqlType::Float4 => "real",
    SqlType::Float8 => "double precision",
    SqlType::VarBit => "bit varying",
    SqlType::Timestamp => "timestamp without time zone",
    SqlType::TimestampTz => "timestamp with time zone",
    SqlType::Time => "time without time zone",
    SqlType::TimeTz => "time with time zone",
    _ => ty.name(),
  }
}

/// Rejects a frame whose bounds or `RANGE` offset cannot describe a legal frame.
///
/// Empty frames such as `ROWS BETWEEN 2 FOLLOWING AND 1 FOLLOWING` are valid;
/// only the directional rules and `RANGE` offset restrictions are errors.
pub fn validate_frame(
  frame: FrameSpec,
  order_key_li: &[SortKeySpec],
  order_ty_li: &[SqlType],
) -> Result<()> {
  let end = frame.end.unwrap_or(FrameBound::CurrentRow);
  if matches!(frame.start, FrameBound::UnboundedFollowing) {
    return Err(Error::InvalidWindowFrame(
      "frame start cannot be UNBOUNDED FOLLOWING",
    ));
  }
  if matches!(end, FrameBound::UnboundedPreceding) {
    return Err(Error::InvalidWindowFrame(
      "frame end cannot be UNBOUNDED PRECEDING",
    ));
  }
  if let FrameBound::Preceding(offset) | FrameBound::Following(offset) = frame.start
    && offset < 0
  {
    return Err(Error::InvalidWindowFrame(
      "frame start offset must not be negative",
    ));
  }
  if let FrameBound::Preceding(offset) | FrameBound::Following(offset) = end
    && offset < 0
  {
    return Err(Error::InvalidWindowFrame(
      "frame end offset must not be negative",
    ));
  }
  match (frame.start, end) {
    (FrameBound::CurrentRow | FrameBound::Following(_), FrameBound::Preceding(_)) => {
      return Err(Error::InvalidWindowFrame(
        "frame start cannot be followed by a preceding end",
      ));
    }
    (FrameBound::Following(_), FrameBound::CurrentRow) => {
      return Err(Error::InvalidWindowFrame(
        "frame starting from a following row cannot end at the current row",
      ));
    }
    _ => {}
  }
  if frame.has_range_offset() {
    if order_key_li.len() != 1 {
      return Err(Error::WindowRangeOrderBy);
    }
    let ty = match order_ty_li.first().copied() {
      Some(ty) => ty,
      None => SqlType::Unknown,
    };
    if range_offset_canonical(ty).is_none() {
      return Err(Error::WindowRangeOrderType(pg_type_display(ty)));
    }
  }
  Ok(())
}
