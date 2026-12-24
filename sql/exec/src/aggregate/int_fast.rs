/// Native integer/date grouping key family for the single-column fast path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IntKeyKind {
  /// `int4` column stored as `i32`.
  Int4,
  /// `int8` column stored as `i64`.
  Int8,
  /// `date` column stored as Unix epoch day `i32`.
  Date,
}

impl IntKeyKind {
  fn from_sql_type(ty: SqlType) -> Option<Self> {
    match ty {
      SqlType::Int4 => Some(Self::Int4),
      SqlType::Int8 => Some(Self::Int8),
      SqlType::Date => Some(Self::Date),
      _ => None,
    }
  }

  fn to_owned_datum(self, raw: i64) -> OwnedDatum {
    match self {
      Self::Int4 => OwnedDatum::Int4(raw as i32),
      Self::Int8 => OwnedDatum::Int8(raw),
      Self::Date => OwnedDatum::Date(raw as i32),
    }
  }

  fn to_datum(self, raw: i64) -> Datum<'static> {
    match self {
      Self::Int4 => Datum::Int4(raw as i32),
      Self::Int8 => Datum::Int8(raw),
      Self::Date => Datum::Date(raw as i32),
    }
  }
}

/// One simple aggregate expression eligible for direct lane folding.
#[derive(Debug, Clone, Copy)]
enum IntFastAgg {
  CountStar,
  CountCol(usize),
  SumCol(usize),
  AvgCol(usize),
}

/// Pre-validated plan for single-integer-key hash aggregation.
pub(crate) struct IntFastPlan {
  pub(crate) group_col: usize,
  pub(crate) key_kind: IntKeyKind,
  agg_op_li: Vec<IntFastAgg>,
  agg_func_li: Vec<AggFunc>,
}

fn resolve_bare_col(expr: &ScalarExpr) -> Option<usize> {
  match expr {
    ScalarExpr::Col(col) => Some(*col),
    ScalarExpr::Bound(bound) => {
      if bound.slot.col_map.is_some()
        || !bound.slot.outer_li.is_empty()
        || !bound.slot.subquery_li.is_empty()
        || bound.slot.outer_shared.is_some()
        || bound.slot.subquery_shared.is_some()
      {
        return None;
      }
      let plan_ref = PlanIr::as_ref(&bound.plan);
      match plan_ref.expr.node(bound.expr)? {
        ExprNode::Column(col) => Some(*col as usize),
        _ => None,
      }
    }
    _ => None,
  }
}

impl IntFastPlan {
  /// Returns a fast plan when `set` is one native integer/date column and every
  /// aggregate is a simple `COUNT(*)`, `COUNT(col)`, `SUM(col)`, or `AVG(col)`.
  pub(crate) fn try_new(
    set: &[usize],
    agg_li: &[AggSpec],
    input_out_ty: &[SqlType],
  ) -> Option<Self> {
    if set.len() != 1 {
      return None;
    }
    let group_col = set[0];
    let key_kind = IntKeyKind::from_sql_type(*input_out_ty.get(group_col)?)?;
    let mut agg_op_li = Vec::with_capacity(agg_li.len());
    let mut agg_func_li = Vec::with_capacity(agg_li.len());
    for agg in agg_li {
      if agg.distinct
        || agg.filter.is_some()
        || !agg.order_li.is_empty()
        || agg.partial.is_some()
        || agg.delim.is_some()
        || agg.within_group_dir.is_some()
      {
        return None;
      }
      let op = match agg.func {
        AggFunc::Count => match &agg.arg {
          None => IntFastAgg::CountStar,
          Some(arg) => IntFastAgg::CountCol(resolve_bare_col(arg)?),
        },
        AggFunc::Sum => IntFastAgg::SumCol(resolve_bare_col(agg.arg.as_ref()?)?),
        AggFunc::Avg => IntFastAgg::AvgCol(resolve_bare_col(agg.arg.as_ref()?)?),
        _ => return None,
      };
      agg_op_li.push(op);
      agg_func_li.push(agg.func);
    }
    Some(Self {
      group_col,
      key_kind,
      agg_op_li,
      agg_func_li,
    })
  }
}

/// Outcome of folding one chunk into [`IntGroupTable`].
pub(crate) enum IntFoldOutcome {
  /// Entire chunk folded cleanly.
  Done,
  /// Work memory or pressure limit reached; remaining rows start at index.
  SpillFrom(usize),
  /// Chunk uses an unsupported runtime column representation; fall back.
  Fallback,
}

/// Borrowed native key lane for one chunk.
enum KeyLane<'a> {
  I32(&'a [i32], Option<&'a [u64]>),
  I64(&'a [i64], Option<&'a [u64]>),
}

impl KeyLane<'_> {
  #[inline]
  fn get(&self, phys: usize) -> Option<i64> {
    match self {
      Self::I32(slice, null) => {
        if is_null_bit(*null, phys) {
          None
        } else {
          slice.get(phys).map(|&v| i64::from(v))
        }
      }
      Self::I64(slice, null) => {
        if is_null_bit(*null, phys) {
          None
        } else {
          slice.get(phys).copied()
        }
      }
    }
  }
}

/// Borrowed native value lane for one `SUM`/`AVG` or `COUNT(col)` argument.
enum AggLane<'a> {
  CountStar,
  CountAny(&'a ColumnVec),
  SumI32(&'a [i32], Option<&'a [u64]>),
  SumI64(&'a [i64], Option<&'a [u64]>),
  SumF32(&'a [f32], Option<&'a [u64]>),
  SumF64(&'a [f64], Option<&'a [u64]>),
  SumDec64(&'a [i64], i16, Option<&'a [u64]>),
  SumDec128(&'a [i128], i16, Option<&'a [u64]>),
}

#[inline]
fn is_null_bit(null: Option<&[u64]>, phys: usize) -> bool {
  null.is_some_and(|words| {
    words
      .get(phys / 64)
      .is_some_and(|w| w & (1_u64 << (phys % 64)) != 0)
  })
}

/// Flat single-integer-key hash group table avoiding byte-key encoding and
/// per-group `Vec` allocations.
pub(crate) struct IntGroupTable {
  pub(crate) group_col: usize,
  pub(crate) key_kind: IntKeyKind,
  pub(crate) agg_cnt: usize,
  pub(crate) map: HashMap<i64, usize>,
  pub(crate) null_group: Option<usize>,
  pub(crate) key_li: Vec<Option<i64>>,
  pub(crate) agg_state_li: Vec<AggState>,
  pub(crate) byte: usize,
}

impl IntGroupTable {
  pub(crate) fn new(plan: &IntFastPlan) -> Self {
    Self {
      group_col: plan.group_col,
      key_kind: plan.key_kind,
      agg_cnt: plan.agg_op_li.len(),
      map: HashMap::default(),
      null_group: None,
      key_li: Vec::new(),
      agg_state_li: Vec::new(),
      byte: 0,
    }
  }

  #[inline]
  pub(crate) const fn group_len(&self) -> usize {
    self.key_li.len()
  }

  #[inline]
  pub(crate) const fn byte(&self) -> usize {
    self.byte
  }

  /// Bytes accounted per newly inserted group entry.
  #[inline]
  fn entry_overhead(agg_cnt: usize) -> usize {
    size_of::<i64>()
      .saturating_add(size_of::<usize>())
      .saturating_add(64)
      .saturating_add(size_of::<Option<i64>>())
      .saturating_add(agg_cnt.saturating_mul(size_of::<AggState>()))
  }

  /// Folds one chunk directly from native column slices without `datum_li_into`
  /// or `SmallVec` key encoding.
  pub(crate) fn fold_chunk<D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
    &mut self,
    plan: &IntFastPlan,
    chunk: &DataChunk,
    work_mem: usize,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<IntFoldOutcome> {
    let Some(key_col_vec) = chunk.lane(plan.group_col) else {
      return Ok(IntFoldOutcome::Fallback);
    };
    let key_null = key_col_vec.null_word_li();
    let key_lane = match plan.key_kind {
      IntKeyKind::Int4 => {
        let Some(slice) = key_col_vec.i32_lane() else {
          return Ok(IntFoldOutcome::Fallback);
        };
        KeyLane::I32(slice, key_null)
      }
      IntKeyKind::Int8 => {
        let Some(slice) = key_col_vec.i64_lane() else {
          return Ok(IntFoldOutcome::Fallback);
        };
        KeyLane::I64(slice, key_null)
      }
      IntKeyKind::Date => {
        let Some(slice) = key_col_vec.date_lane() else {
          return Ok(IntFoldOutcome::Fallback);
        };
        KeyLane::I32(slice, key_null)
      }
    };
    let mut agg_lane_li: SmallVec<[AggLane<'_>; 8]> = SmallVec::with_capacity(plan.agg_op_li.len());
    for &op in &plan.agg_op_li {
      let lane = match op {
        IntFastAgg::CountStar => AggLane::CountStar,
        IntFastAgg::CountCol(col) => {
          let Some(lane) = chunk.lane(col) else {
            return Ok(IntFoldOutcome::Fallback);
          };
          AggLane::CountAny(lane)
        }
        IntFastAgg::SumCol(col) | IntFastAgg::AvgCol(col) => {
          let Some(lane) = chunk.lane(col) else {
            return Ok(IntFoldOutcome::Fallback);
          };
          let null = lane.null_word_li();
          if let Some(s) = lane.i32_lane() {
            AggLane::SumI32(s, null)
          } else if let Some(s) = lane.i64_lane() {
            AggLane::SumI64(s, null)
          } else if let Some(s) = lane.f32_lane() {
            AggLane::SumF32(s, null)
          } else if let Some(s) = lane.f64_lane() {
            AggLane::SumF64(s, null)
          } else if let Some((s, sc)) = lane.decimal64_lane() {
            AggLane::SumDec64(s, sc, null)
          } else if let Some((s, sc)) = lane.decimal128_lane() {
            AggLane::SumDec128(s, sc, null)
          } else {
            return Ok(IntFoldOutcome::Fallback);
          }
        }
      };
      agg_lane_li.push(lane);
    }

    let row_cnt = chunk.row_len();
    let sel_row_li = chunk.sel_row_li();
    let agg_cnt = self.agg_cnt;
    let entry_byte = Self::entry_overhead(agg_cnt);
    for row in 0..row_cnt {
      ctx.tick(row)?;
      let phys = match sel_row_li {
        None => row,
        Some(sel) => sel[row] as usize,
      };
      let key_opt = key_lane.get(phys);
      let group_idx = match key_opt {
        None => match self.null_group {
          Some(idx) => idx,
          None => {
            let idx = self.key_li.len();
            self.null_group = Some(idx);
            self.key_li.push(None);
            for &func in &plan.agg_func_li {
              self.agg_state_li.push(AggState::new(func));
            }
            self.byte = self.byte.saturating_add(entry_byte);
            idx
          }
        },
        Some(key) => match self.map.get(&key) {
          Some(&idx) => idx,
          None => {
            let idx = self.key_li.len();
            self.map.insert(key, idx);
            self.key_li.push(Some(key));
            for &func in &plan.agg_func_li {
              self.agg_state_li.push(AggState::new(func));
            }
            self.byte = self.byte.saturating_add(entry_byte);
            idx
          }
        },
      };
      let base = group_idx * agg_cnt;
      for (a_idx, lane) in agg_lane_li.iter().enumerate() {
        let Some(state) = self.agg_state_li.get_mut(base + a_idx) else {
          continue;
        };
        match lane {
          AggLane::CountStar => state.feed_count_borrowed(false),
          AggLane::CountAny(col_vec) => state.feed_count_borrowed(col_vec.is_null(phys)),
          AggLane::SumI32(slice, null) => {
            if !is_null_bit(*null, phys)
              && let Some(&v) = slice.get(phys)
            {
              let delta = state.feed_sum_i64_fast(i64::from(v));
              self.byte = self.byte.saturating_add(delta);
            }
          }
          AggLane::SumI64(slice, null) => {
            if !is_null_bit(*null, phys)
              && let Some(&v) = slice.get(phys)
            {
              let delta = state.feed_sum_i64_fast(v);
              self.byte = self.byte.saturating_add(delta);
            }
          }
          AggLane::SumF32(slice, null) => {
            if !is_null_bit(*null, phys)
              && let Some(&v) = slice.get(phys)
            {
              state.feed_sum_f64_fast(f64::from(v));
            }
          }
          AggLane::SumF64(slice, null) => {
            if !is_null_bit(*null, phys)
              && let Some(&v) = slice.get(phys)
            {
              state.feed_sum_f64_fast(v);
            }
          }
          AggLane::SumDec64(slice, scale, null) => {
            if !is_null_bit(*null, phys)
              && let Some(&v) = slice.get(phys)
            {
              let delta = state.feed_sum_dec_small_fast(i128::from(v), *scale);
              self.byte = self.byte.saturating_add(delta);
            }
          }
          AggLane::SumDec128(slice, scale, null) => {
            if !is_null_bit(*null, phys)
              && let Some(&v) = slice.get(phys)
            {
              let delta = state.feed_sum_dec_small_fast(v, *scale);
              self.byte = self.byte.saturating_add(delta);
            }
          }
        }
      }
      if self.byte > work_mem || ctx.mem_pressure().should_spill() {
        return Ok(IntFoldOutcome::SpillFrom(row.saturating_add(1)));
      }
    }
    Ok(IntFoldOutcome::Done)
  }

  /// Finalizes groups `cursor..end` directly into a [`DataChunk`] without
  /// materializing per-group `Vec<OwnedDatum>` entries.
  pub(crate) fn emit_page<D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
    &self,
    range: Range<usize>,
    group_col_li: &[usize],
    agg_li: &[AggSpec],
    out_ty: &[SqlType],
    ctx: &ExecContext<D, P, B>,
  ) -> Result<DataChunk> {
    let cursor = range.start;
    let end = range.end;
    let row_cnt = end.saturating_sub(cursor);
    let mut chunk = DataChunk::with_lane_capacity(out_ty.to_vec(), row_cnt);
    let agg_ty_slice = out_ty.get(group_col_li.len()..).unwrap_or(&[]);
    let agg_cnt = self.agg_cnt;
    for (offset, key_opt) in self.key_li[cursor..end].iter().enumerate() {
      ctx.tick(offset)?;
      let g_idx = cursor + offset;
      for (out_col, col) in group_col_li.iter().enumerate() {
        let datum = if *col == self.group_col {
          key_opt.map_or(Datum::Null, |v| self.key_kind.to_datum(v))
        } else {
          Datum::Null
        };
        chunk.push_cell(out_col, datum)?;
      }
      let base = g_idx * agg_cnt;
      for (agg_index, agg) in agg_li.iter().enumerate() {
        let ty = agg_ty_slice
          .get(agg_index)
          .copied()
          .unwrap_or(SqlType::Numeric);
        let value = match self.agg_state_li.get(base + agg_index) {
          Some(slot) => slot.finalize_typed(agg.func, ty, &agg.order_li, agg.within_group_dir, ctx)?,
          None => OwnedDatum::Null,
        };
        chunk.push_cell(group_col_li.len().saturating_add(agg_index), value.as_datum())?;
      }
    }
    chunk.finish_row_cnt(row_cnt);
    Ok(chunk)
  }

  /// Converts accumulated state into the generic [`GroupValueLi`] for spilling.
  pub(crate) fn into_group_value_li(self) -> GroupValueLi {
    let mut out = Vec::with_capacity(self.key_li.len());
    let mut iter = self.agg_state_li.into_iter();
    for key_opt in self.key_li {
      let key_val = key_opt.map_or(OwnedDatum::Null, |v| self.key_kind.to_owned_datum(v));
      let mut state_li = Vec::with_capacity(self.agg_cnt);
      for _ in 0..self.agg_cnt {
        if let Some(state) = iter.next() {
          state_li.push(state);
        }
      }
      out.push((vec![key_val], GroupState::from_state_li(state_li)));
    }
    out
  }

  /// Converts accumulated state into a generic [`GroupTable`] on lane fallback.
  pub(crate) fn into_group_table(self) -> Result<GroupTable> {
    let key_kind = self.key_kind;
    let group_col = self.group_col;
    let agg_cnt = self.agg_cnt;
    let mut table = GroupTable::with_capacity(self.key_li.len());
    let mut key_buf: SmallVec<[u8; 32]> = SmallVec::new();
    let mut raw_buf: SmallVec<[u8; 64]> = SmallVec::new();
    let mut iter = self.agg_state_li.into_iter();
    for key_opt in self.key_li {
      let key_owned = key_opt.map_or(OwnedDatum::Null, |v| key_kind.to_owned_datum(v));
      let key_datum = key_owned.as_datum();
      let mut state_li = Vec::with_capacity(agg_cnt);
      for _ in 0..agg_cnt {
        if let Some(state) = iter.next() {
          state_li.push(state);
        }
      }
      let col_slice = [key_datum];
      let _ = group_col;
      encode_group_key_into_small(&col_slice, &[0], &mut key_buf, &mut raw_buf)?;
      let index = table.group_li.len();
      table.map.insert(key_buf.clone(), index);
      table.push_group(vec![key_owned], GroupState::from_state_li(state_li));
    }
    Ok(table)
  }
}

impl AggState {
  /// Direct primitive `i64` accumulation for `SUM`/`AVG`.
  ///
  /// Returns the heap byte delta when an inline decimal spills to `BigDecimal`.
  #[inline]
  pub(crate) fn feed_sum_i64_fast(&mut self, raw: i64) -> usize {
    let (int, dec, float, mode, cnt) = match self {
      Self::Sum {
        int,
        dec,
        float,
        mode,
        cnt,
      }
      | Self::Avg {
        int,
        dec,
        float,
        mode,
        cnt,
      } => (int, dec, float, mode, cnt),
      _ => return 0,
    };
    let before = dec.as_ref().map_or(0, SumDecimal::heap_byte);
    let raw128 = i128::from(raw);
    match mode {
      SumMode::Float => *float += raw128 as f64,
      SumMode::Numeric => match dec.as_mut() {
        Some(d) => d.push_int(raw128),
        None => *dec = Some(SumDecimal::from_small(raw128, 0)),
      },
      SumMode::Int => match int.checked_add(raw128) {
        Some(total) => *int = total,
        None => {
          let mut d = SumDecimal::from_small(*int, 0);
          d.push_int(raw128);
          *dec = Some(d);
          *mode = SumMode::Numeric;
        }
      },
    }
    *cnt = cnt.saturating_add(1);
    let after = dec.as_ref().map_or(0, SumDecimal::heap_byte);
    after.saturating_sub(before)
  }

  /// Direct primitive `f64` accumulation for `SUM`/`AVG`.
  #[inline]
  pub(crate) fn feed_sum_f64_fast(&mut self, raw: f64) {
    let (int, dec, float, mode, cnt) = match self {
      Self::Sum {
        int,
        dec,
        float,
        mode,
        cnt,
      }
      | Self::Avg {
        int,
        dec,
        float,
        mode,
        cnt,
      } => (int, dec, float, mode, cnt),
      _ => return,
    };
    if *mode != SumMode::Float {
      *float = sum_f64(*int, dec.as_ref(), *float, *mode);
      *mode = SumMode::Float;
    }
    *float += raw;
    *cnt = cnt.saturating_add(1);
  }

  /// Direct inline decimal accumulation for `SUM`/`AVG`.
  ///
  /// Returns the heap byte delta when an inline decimal spills to `BigDecimal`.
  #[inline]
  pub(crate) fn feed_sum_dec_small_fast(&mut self, coef: i128, scale: i16) -> usize {
    let (int, dec, float, mode, cnt) = match self {
      Self::Sum {
        int,
        dec,
        float,
        mode,
        cnt,
      }
      | Self::Avg {
        int,
        dec,
        float,
        mode,
        cnt,
      } => (int, dec, float, mode, cnt),
      _ => return 0,
    };
    let before = dec.as_ref().map_or(0, SumDecimal::heap_byte);
    match mode {
      SumMode::Float => {
        *float += SumDecimal::from_small(coef, scale).to_f64().unwrap_or(0.0);
      }
      SumMode::Numeric => match dec.as_mut() {
        Some(d) => d.push_small(coef, scale),
        None => *dec = Some(SumDecimal::from_small(coef, scale)),
      },
      SumMode::Int => {
        let mut d = SumDecimal::from_small(*int, 0);
        d.push_small(coef, scale);
        *dec = Some(d);
        *mode = SumMode::Numeric;
      }
    }
    *cnt = cnt.saturating_add(1);
    let after = dec.as_ref().map_or(0, SumDecimal::heap_byte);
    after.saturating_sub(before)
  }
}
