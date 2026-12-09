fn scan_aggregate_pair_expr<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  frame_view: &FrameView<'_>,
  pos: FramePos,
  func: AggFunc,
  pair: (&ScalarExpr, &ScalarExpr),
  out_ty: Option<SqlType>,
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  let FramePos {
    start,
    end,
    position,
  } = pos;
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
    let first_val = first.eval_in(row, ctx)?;
    let second_val = second.eval_in(row, ctx)?;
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
      let Some(delta) = offset.max(0).checked_mul(sign) else {
        return if is_end { part.row_cnt as i64 } else { 0 };
      };
      let Some(target) = offset_datum(current, delta) else {
        // Out-of-range arithmetic means the boundary lies entirely outside the
        // partition; clamp in the direction the ordering actually moves. A
        // positive delta moves toward larger values, which is past the end for
        // ascending order but before the start for descending order.
        let beyond_end = (delta >= 0) == (part.dir != SortDir::Desc);
        return if beyond_end { part.row_cnt as i64 } else { 0 };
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
    OwnedDatum::Int1(value) => {
      OwnedDatum::Int1(i8::try_from(i64::from(*value).checked_add(delta)?).ok()?)
    }
    OwnedDatum::Int2(value) => {
      OwnedDatum::Int2(i16::try_from(i64::from(*value).checked_add(delta)?).ok()?)
    }
    OwnedDatum::Int4(value) => {
      OwnedDatum::Int4(i32::try_from(i64::from(*value).checked_add(delta)?).ok()?)
    }
    OwnedDatum::Int8(value) => OwnedDatum::Int8(value.checked_add(delta)?),
    OwnedDatum::Uint1(value) => {
      OwnedDatum::Uint1(u8::try_from(i128::from(*value).checked_add(i128::from(delta))?).ok()?)
    }
    OwnedDatum::Uint2(value) => {
      OwnedDatum::Uint2(u16::try_from(i128::from(*value).checked_add(i128::from(delta))?).ok()?)
    }
    OwnedDatum::Uint4(value) => {
      OwnedDatum::Uint4(u32::try_from(i128::from(*value).checked_add(i128::from(delta))?).ok()?)
    }
    OwnedDatum::Uint8(value) => OwnedDatum::Uint8(value.checked_add_signed(delta)?),
    OwnedDatum::Int128(value) => OwnedDatum::Int128(value.get().checked_add(i128::from(delta))?.into()),
    OwnedDatum::Uint128(value) => OwnedDatum::Uint128(value.get().checked_add_signed(i128::from(delta))?.into()),
    OwnedDatum::Float4(value) => OwnedDatum::Float4(*value + delta as f32),
    OwnedDatum::Float8(value) => OwnedDatum::Float8(*value + delta as f64),
    OwnedDatum::Numeric(value) => {
      let decimal = value.to_big_decimal()?;
      OwnedDatum::Numeric(SqlDecimal::finite(decimal + BigDecimal::from(delta)))
    }
    OwnedDatum::Date(value) => {
      OwnedDatum::Date(i32::try_from(i64::from(*value).checked_add(delta)?).ok()?)
    }
    OwnedDatum::Time(value) => OwnedDatum::Time(value.checked_add(delta)?),
    OwnedDatum::Timestamp(value) => OwnedDatum::Timestamp(
      Timestamp::from_microsecond(value.as_microsecond().checked_add(delta)?).ok()?,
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

/// Rejects a frame whose bounds cannot describe any legal frame.
///
/// Empty frames such as `ROWS BETWEEN 2 FOLLOWING AND 1 FOLLOWING` are valid;
/// only the directional rules below are errors in PostgreSQL.
pub fn validate_frame(frame: FrameSpec) -> Result<()> {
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
    (FrameBound::CurrentRow | FrameBound::Following(_), FrameBound::Preceding(_)) => Err(
      Error::InvalidWindowFrame("frame start cannot be followed by a preceding end"),
    ),
    (FrameBound::Following(_), FrameBound::CurrentRow) => Err(Error::InvalidWindowFrame(
      "frame starting from a following row cannot end at the current row",
    )),
    _ => Ok(()),
  }
}
