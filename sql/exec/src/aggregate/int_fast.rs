use jiff::Timestamp;

/// Native fixed-width scalar grouping key family for the single-column fast path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IntKeyKind {
  Bool,
  Int1,
  Int2,
  Int4,
  Int8,
  Uint1,
  Uint2,
  Uint4,
  Uint8,
  Oid,
  Date,
  Time,
  Timestamp,
}

impl IntKeyKind {
  fn from_sql_type(ty: SqlType) -> Option<Self> {
    match ty {
      SqlType::Bool => Some(Self::Bool),
      SqlType::Int1 => Some(Self::Int1),
      SqlType::Int2 => Some(Self::Int2),
      SqlType::Int4 => Some(Self::Int4),
      SqlType::Int8 => Some(Self::Int8),
      SqlType::Uint1 => Some(Self::Uint1),
      SqlType::Uint2 => Some(Self::Uint2),
      SqlType::Uint4 => Some(Self::Uint4),
      SqlType::Uint8 => Some(Self::Uint8),
      SqlType::Oid => Some(Self::Oid),
      SqlType::Date => Some(Self::Date),
      SqlType::Time => Some(Self::Time),
      SqlType::Timestamp | SqlType::TimestampTz => Some(Self::Timestamp),
      _ => None,
    }
  }

  fn to_owned_datum(self, raw: u64) -> Result<OwnedDatum> {
    self.to_datum(raw).map(Datum::into_owned)
  }

  fn to_datum(self, raw: u64) -> Result<Datum<'static>> {
    Ok(match self {
      Self::Bool => Datum::Bool(raw != 0),
      Self::Int1 => Datum::Int1(raw as i8),
      Self::Int2 => Datum::Int2(raw as i16),
      Self::Int4 => Datum::Int4(raw as i32),
      Self::Int8 => Datum::Int8(raw as i64),
      Self::Uint1 => Datum::Uint1(raw as u8),
      Self::Uint2 => Datum::Uint2(raw as u16),
      Self::Uint4 => Datum::Uint4(raw as u32),
      Self::Uint8 => Datum::Uint8(raw),
      Self::Oid => Datum::Oid(raw as u32),
      Self::Date => Datum::Date(raw as i32),
      Self::Time => Datum::Time(raw as i64),
      Self::Timestamp => Timestamp::from_microsecond(raw as i64)
        .map(Datum::Timestamp)
        .map_err(|_| Error::Invalid("timestamp key out of range"))?,
    })
  }
}

/// One simple aggregate expression eligible for direct lane folding.
#[derive(Debug, Clone, Copy)]
enum IntFastAgg {
  CountStar,
  CountCol(usize),
  SumCol(usize),
  AvgCol(usize),
  MinCol(usize),
  MaxCol(usize),
}

const fn is_fast_sum_avg_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Int1
      | SqlType::Int2
      | SqlType::Int4
      | SqlType::Int8
      | SqlType::Uint1
      | SqlType::Uint2
      | SqlType::Uint4
      | SqlType::Uint8
      | SqlType::Oid
      | SqlType::Float4
      | SqlType::Float8
      | SqlType::Numeric
      | SqlType::Money
  )
}

/// Pre-validated plan for single-scalar-key hash aggregation.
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
  /// Returns a fast plan when `set` is one supported fixed-width scalar column
  /// and every aggregate is a simple `COUNT(*)`, `COUNT(col)`, `SUM(col)`,
  /// `AVG(col)`, `MIN(col)`, or `MAX(col)`.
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
        AggFunc::Sum | AggFunc::Avg => {
          let col = resolve_bare_col(agg.arg.as_ref()?)?;
          if !is_fast_sum_avg_type(*input_out_ty.get(col)?) {
            return None;
          }
          if agg.func == AggFunc::Sum {
            IntFastAgg::SumCol(col)
          } else {
            IntFastAgg::AvgCol(col)
          }
        }
        AggFunc::Min | AggFunc::Max => {
          let col = resolve_bare_col(agg.arg.as_ref()?)?;
          if IntKeyKind::from_sql_type(*input_out_ty.get(col)?).is_none() {
            return None;
          }
          if agg.func == AggFunc::Min {
            IntFastAgg::MinCol(col)
          } else {
            IntFastAgg::MaxCol(col)
          }
        }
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
  Bool(&'a ColumnVec),
  I8(&'a [i8], Option<&'a [u64]>),
  I16(&'a [i16], Option<&'a [u64]>),
  I32(&'a [i32], Option<&'a [u64]>),
  I64(&'a [i64], Option<&'a [u64]>),
  U8(&'a [u8], Option<&'a [u64]>),
  U16(&'a [u16], Option<&'a [u64]>),
  U32(&'a [u32], Option<&'a [u64]>),
  U64(&'a [u64], Option<&'a [u64]>),
  Timestamp(&'a [Timestamp], Option<&'a [u64]>),
}

impl KeyLane<'_> {
  fn resolve(key_kind: IntKeyKind, key_col_vec: &ColumnVec) -> Option<KeyLane<'_>> {
    let key_null = key_col_vec.null_word_li();
    match (key_kind, key_col_vec) {
      (IntKeyKind::Bool, ColumnVec::Bool(_)) => Some(KeyLane::Bool(key_col_vec)),
      (IntKeyKind::Int1, ColumnVec::Int1(buf)) => Some(KeyLane::I8(&buf.value_li, key_null)),
      (IntKeyKind::Int2, ColumnVec::Int2(buf)) => Some(KeyLane::I16(&buf.value_li, key_null)),
      (IntKeyKind::Int4, ColumnVec::Int4(buf)) => Some(KeyLane::I32(&buf.value_li, key_null)),
      (IntKeyKind::Int8, ColumnVec::Int8(buf)) => Some(KeyLane::I64(&buf.value_li, key_null)),
      (IntKeyKind::Uint1, ColumnVec::Uint1(buf)) => Some(KeyLane::U8(&buf.value_li, key_null)),
      (IntKeyKind::Uint2, ColumnVec::Uint2(buf)) => Some(KeyLane::U16(&buf.value_li, key_null)),
      (IntKeyKind::Uint4, ColumnVec::Uint4(buf)) => Some(KeyLane::U32(&buf.value_li, key_null)),
      (IntKeyKind::Uint8, ColumnVec::Uint8(buf)) => Some(KeyLane::U64(&buf.value_li, key_null)),
      (IntKeyKind::Oid, ColumnVec::Oid(buf)) => Some(KeyLane::U32(&buf.value_li, key_null)),
      (IntKeyKind::Date, ColumnVec::Date(buf)) => Some(KeyLane::I32(&buf.value_li, key_null)),
      (IntKeyKind::Time, ColumnVec::Time(buf)) => Some(KeyLane::I64(&buf.value_li, key_null)),
      (IntKeyKind::Timestamp, ColumnVec::Timestamp(buf)) => {
        // Sub-microsecond timestamps require 96-bit equality in generic GroupTable.
        if buf
          .value_li
          .iter()
          .enumerate()
          .any(|(idx, ts)| !is_null_bit(key_null, idx) && ts.subsec_nanosecond() % 1_000 != 0)
        {
          None
        } else {
          Some(KeyLane::Timestamp(&buf.value_li, key_null))
        }
      }
      _ => None,
    }
  }

  #[inline]
  fn get(&self, phys: usize) -> Option<u64> {
    match self {
      Self::Bool(col_vec) => (!col_vec.is_null(phys))
        .then(|| col_vec.bool_at(phys).map(u64::from))
        .flatten(),
      Self::I8(s, n) => get_fixed(s, *n, phys, |v| i64::from(v) as u64),
      Self::I16(s, n) => get_fixed(s, *n, phys, |v| i64::from(v) as u64),
      Self::I32(s, n) => get_fixed(s, *n, phys, |v| i64::from(v) as u64),
      Self::I64(s, n) => get_fixed(s, *n, phys, |v| v as u64),
      Self::U8(s, n) => get_fixed(s, *n, phys, u64::from),
      Self::U16(s, n) => get_fixed(s, *n, phys, u64::from),
      Self::U32(s, n) => get_fixed(s, *n, phys, u64::from),
      Self::U64(s, n) => get_fixed(s, *n, phys, |v| v),
      Self::Timestamp(s, n) => get_fixed(s, *n, phys, |ts| ts.as_microsecond() as u64),
    }
  }
}

/// Borrowed native value lane for one `COUNT`/`SUM`/`AVG`/`MIN`/`MAX` argument.
enum AggLane<'a> {
  CountStar,
  CountAny(&'a ColumnVec),
  SumI8(&'a [i8], Option<&'a [u64]>),
  SumI16(&'a [i16], Option<&'a [u64]>),
  SumI32(&'a [i32], Option<&'a [u64]>),
  SumI64(&'a [i64], Option<&'a [u64]>),
  SumU8(&'a [u8], Option<&'a [u64]>),
  SumU16(&'a [u16], Option<&'a [u64]>),
  SumU32(&'a [u32], Option<&'a [u64]>),
  SumU64(&'a [u64], Option<&'a [u64]>),
  SumF32(&'a [f32], Option<&'a [u64]>),
  SumF64(&'a [f64], Option<&'a [u64]>),
  SumDec64(&'a [i64], i16, Option<&'a [u64]>),
  SumDec128(&'a [i128], i16, Option<&'a [u64]>),
  ExtremeBool(&'a ColumnVec),
  ExtremeI8(&'a [i8], Option<&'a [u64]>),
  ExtremeI16(&'a [i16], Option<&'a [u64]>),
  ExtremeI32(&'a [i32], Option<&'a [u64]>),
  ExtremeI64(&'a [i64], Option<&'a [u64]>),
  ExtremeU8(&'a [u8], Option<&'a [u64]>),
  ExtremeU16(&'a [u16], Option<&'a [u64]>),
  ExtremeU32(&'a [u32], Option<&'a [u64]>),
  ExtremeU64(&'a [u64], Option<&'a [u64]>),
  ExtremeOid(&'a [u32], Option<&'a [u64]>),
  ExtremeDate(&'a [i32], Option<&'a [u64]>),
  ExtremeTime(&'a [i64], Option<&'a [u64]>),
  ExtremeTimestamp(&'a [Timestamp], Option<&'a [u64]>),
}

impl AggLane<'_> {
  fn resolve(op: IntFastAgg, chunk: &DataChunk) -> Option<AggLane<'_>> {
    match op {
      IntFastAgg::CountStar => Some(AggLane::CountStar),
      IntFastAgg::CountCol(col) => Some(AggLane::CountAny(chunk.lane(col)?)),
      IntFastAgg::SumCol(col) | IntFastAgg::AvgCol(col) => {
        let lane = chunk.lane(col)?;
        let null = lane.null_word_li();
        match lane {
          ColumnVec::Int1(buf) => Some(AggLane::SumI8(&buf.value_li, null)),
          ColumnVec::Int2(buf) => Some(AggLane::SumI16(&buf.value_li, null)),
          ColumnVec::Int4(buf) => Some(AggLane::SumI32(&buf.value_li, null)),
          ColumnVec::Int8(buf) => Some(AggLane::SumI64(&buf.value_li, null)),
          ColumnVec::Uint1(buf) => Some(AggLane::SumU8(&buf.value_li, null)),
          ColumnVec::Uint2(buf) => Some(AggLane::SumU16(&buf.value_li, null)),
          ColumnVec::Uint4(buf) | ColumnVec::Oid(buf) => Some(AggLane::SumU32(&buf.value_li, null)),
          ColumnVec::Uint8(buf) => Some(AggLane::SumU64(&buf.value_li, null)),
          ColumnVec::Float4(buf) => Some(AggLane::SumF32(&buf.value_li, null)),
          ColumnVec::Float8(buf) => Some(AggLane::SumF64(&buf.value_li, null)),
          ColumnVec::Decimal64 { buf, scale, .. } => {
            Some(AggLane::SumDec64(&buf.value_li, *scale, null))
          }
          ColumnVec::Decimal128 { buf, scale, .. } => {
            Some(AggLane::SumDec128(&buf.value_li, *scale, null))
          }
          _ => None,
        }
      }
      IntFastAgg::MinCol(col) | IntFastAgg::MaxCol(col) => {
        let lane = chunk.lane(col)?;
        let null = lane.null_word_li();
        match lane {
          ColumnVec::Bool(_) => Some(AggLane::ExtremeBool(lane)),
          ColumnVec::Int1(buf) => Some(AggLane::ExtremeI8(&buf.value_li, null)),
          ColumnVec::Int2(buf) => Some(AggLane::ExtremeI16(&buf.value_li, null)),
          ColumnVec::Int4(buf) => Some(AggLane::ExtremeI32(&buf.value_li, null)),
          ColumnVec::Int8(buf) => Some(AggLane::ExtremeI64(&buf.value_li, null)),
          ColumnVec::Uint1(buf) => Some(AggLane::ExtremeU8(&buf.value_li, null)),
          ColumnVec::Uint2(buf) => Some(AggLane::ExtremeU16(&buf.value_li, null)),
          ColumnVec::Uint4(buf) => Some(AggLane::ExtremeU32(&buf.value_li, null)),
          ColumnVec::Uint8(buf) => Some(AggLane::ExtremeU64(&buf.value_li, null)),
          ColumnVec::Oid(buf) => Some(AggLane::ExtremeOid(&buf.value_li, null)),
          ColumnVec::Date(buf) => Some(AggLane::ExtremeDate(&buf.value_li, null)),
          ColumnVec::Time(buf) => Some(AggLane::ExtremeTime(&buf.value_li, null)),
          ColumnVec::Timestamp(buf) => Some(AggLane::ExtremeTimestamp(&buf.value_li, null)),
          _ => None,
        }
      }
    }
  }

  #[inline]
  fn feed(&self, state: &mut AggState, phys: usize) -> usize {
    macro_rules! on_valid {
      ($slice:expr, $null:expr, $f:expr) => {
        if !is_null_bit($null, phys)
          && let Some(&v) = $slice.get(phys)
        {
          $f(v)
        }
      };
    }
    macro_rules! ext {
      ($val:expr, $variant:ident) => {
        state.feed_extreme_fast(
          $val,
          |d| match d {
            OwnedDatum::$variant(c) => Some(*c),
            _ => None,
          },
          OwnedDatum::$variant,
        )
      };
    }
    let mut delta = 0;
    match self {
      Self::CountStar => state.feed_count_borrowed(false),
      Self::CountAny(col_vec) => state.feed_count_borrowed(col_vec.is_null(phys)),
      Self::SumI8(s, n) => on_valid!(s, *n, |v| delta = state.feed_sum_i128_fast(i128::from(v))),
      Self::SumI16(s, n) => on_valid!(s, *n, |v| delta = state.feed_sum_i128_fast(i128::from(v))),
      Self::SumI32(s, n) => on_valid!(s, *n, |v| delta = state.feed_sum_i128_fast(i128::from(v))),
      Self::SumI64(s, n) => on_valid!(s, *n, |v| delta = state.feed_sum_i128_fast(i128::from(v))),
      Self::SumU8(s, n) => on_valid!(s, *n, |v| delta = state.feed_sum_i128_fast(i128::from(v))),
      Self::SumU16(s, n) => on_valid!(s, *n, |v| delta = state.feed_sum_i128_fast(i128::from(v))),
      Self::SumU32(s, n) => on_valid!(s, *n, |v| delta = state.feed_sum_i128_fast(i128::from(v))),
      Self::SumU64(s, n) => on_valid!(s, *n, |v| delta = state.feed_sum_i128_fast(i128::from(v))),
      Self::SumF32(s, n) => on_valid!(s, *n, |v| state.feed_sum_f64_fast(f64::from(v))),
      Self::SumF64(s, n) => on_valid!(s, *n, |v| state.feed_sum_f64_fast(v)),
      Self::SumDec64(s, sc, n) => {
        on_valid!(s, *n, |v| delta =
          state.feed_sum_dec_small_fast(i128::from(v), *sc));
      }
      Self::SumDec128(s, sc, n) => {
        on_valid!(s, *n, |v| delta = state.feed_sum_dec_small_fast(v, *sc));
      }
      Self::ExtremeBool(cv) => {
        if !cv.is_null(phys)
          && let Some(v) = cv.bool_at(phys)
        {
          ext!(v, Bool);
        }
      }
      Self::ExtremeI8(s, n) => on_valid!(s, *n, |v| ext!(v, Int1)),
      Self::ExtremeI16(s, n) => on_valid!(s, *n, |v| ext!(v, Int2)),
      Self::ExtremeI32(s, n) => on_valid!(s, *n, |v| ext!(v, Int4)),
      Self::ExtremeI64(s, n) => on_valid!(s, *n, |v| ext!(v, Int8)),
      Self::ExtremeU8(s, n) => on_valid!(s, *n, |v| ext!(v, Uint1)),
      Self::ExtremeU16(s, n) => on_valid!(s, *n, |v| ext!(v, Uint2)),
      Self::ExtremeU32(s, n) => on_valid!(s, *n, |v| ext!(v, Uint4)),
      Self::ExtremeU64(s, n) => on_valid!(s, *n, |v| ext!(v, Uint8)),
      Self::ExtremeOid(s, n) => on_valid!(s, *n, |v| ext!(v, Oid)),
      Self::ExtremeDate(s, n) => on_valid!(s, *n, |v| ext!(v, Date)),
      Self::ExtremeTime(s, n) => on_valid!(s, *n, |v| ext!(v, Time)),
      Self::ExtremeTimestamp(s, n) => on_valid!(s, *n, |v| ext!(v, Timestamp)),
    }
    delta
  }
}

#[inline]
fn get_fixed<T: Copy>(
  slice: &[T],
  null: Option<&[u64]>,
  phys: usize,
  conv: fn(T) -> u64,
) -> Option<u64> {
  if is_null_bit(null, phys) {
    None
  } else {
    slice.get(phys).copied().map(conv)
  }
}

#[inline]
fn is_null_bit(null: Option<&[u64]>, phys: usize) -> bool {
  null.is_some_and(|words| bitmap_get(words, phys))
}

use flat_ht::FlatGroupTable;

/// Flat single-scalar-key hash group table backed by SIMD `FlatGroupTable`,
/// avoiding byte-key encoding and per-group `Vec` allocations.
pub(crate) struct IntGroupTable {
  pub(crate) group_col: usize,
  pub(crate) key_kind: IntKeyKind,
  pub(crate) agg_cnt: usize,
  pub(crate) table: FlatGroupTable,
  pub(crate) null_agg_li: Option<Vec<AggState>>,
  pub(crate) key_li: Vec<u64>,
  pub(crate) agg_state_li: Vec<AggState>,
  pub(crate) entry_byte: usize,
}

impl IntGroupTable {
  pub(crate) fn new(plan: &IntFastPlan) -> Self {
    Self {
      group_col: plan.group_col,
      key_kind: plan.key_kind,
      agg_cnt: plan.agg_op_li.len(),
      table: FlatGroupTable::new(0),
      null_agg_li: None,
      key_li: Vec::new(),
      agg_state_li: Vec::new(),
      entry_byte: 0,
    }
  }

  #[inline]
  pub(crate) const fn group_len(&self) -> usize {
    self.key_li.len() + if self.null_agg_li.is_some() { 1 } else { 0 }
  }

  #[inline]
  pub(crate) fn byte(&self) -> usize {
    self.table.heap_bytes().saturating_add(self.entry_byte)
  }

  /// Bytes accounted per newly inserted non-null group entry outside `FlatGroupTable`.
  #[inline]
  fn entry_overhead(agg_cnt: usize) -> usize {
    size_of::<u64>().saturating_add(agg_cnt.saturating_mul(size_of::<AggState>()))
  }

  /// Bytes accounted when materializing the optional `NULL` group.
  #[inline]
  fn null_entry_overhead(agg_cnt: usize) -> usize {
    size_of::<Vec<AggState>>().saturating_add(agg_cnt.saturating_mul(size_of::<AggState>()))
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
    let Some(key_lane) = KeyLane::resolve(plan.key_kind, key_col_vec) else {
      return Ok(IntFoldOutcome::Fallback);
    };
    let mut agg_lane_li: SmallVec<[AggLane<'_>; 8]> = SmallVec::with_capacity(plan.agg_op_li.len());
    for &op in &plan.agg_op_li {
      let Some(lane) = AggLane::resolve(op, chunk) else {
        return Ok(IntFoldOutcome::Fallback);
      };
      agg_lane_li.push(lane);
    }

    let row_cnt = chunk.row_len();
    let sel_row_li = chunk.sel_row_li();
    let agg_cnt = self.agg_cnt;
    let entry_byte = Self::entry_overhead(agg_cnt);
    let null_entry_byte = Self::null_entry_overhead(agg_cnt);
    for row in 0..row_cnt {
      ctx.tick(row)?;
      let phys = match sel_row_li {
        None => row,
        Some(sel) => sel[row] as usize,
      };
      let state_slice: &mut [AggState] = match key_lane.get(phys) {
        None => {
          if self.null_agg_li.is_none() {
            self.null_agg_li = Some(
              plan
                .agg_func_li
                .iter()
                .copied()
                .map(AggState::new)
                .collect(),
            );
            self.entry_byte = self.entry_byte.saturating_add(null_entry_byte);
          }
          let Some(state_slice) = self.null_agg_li.as_deref_mut() else {
            return Ok(IntFoldOutcome::Fallback);
          };
          state_slice
        }
        Some(key) => {
          let hash = ihash::hash64(&key.to_le_bytes());
          let table = &mut self.table;
          let key_li = &mut self.key_li;
          let (gid, inserted) = table
            .find_or_insert(hash, |cand| key_li.get(cand as usize).copied() == Some(key))
            .map_err(|_| Error::WorkMemExceeded)?;
          if inserted {
            key_li.push(key);
            for &func in &plan.agg_func_li {
              self.agg_state_li.push(AggState::new(func));
            }
            self.entry_byte = self.entry_byte.saturating_add(entry_byte);
          }
          let base = (gid as usize) * agg_cnt;
          let Some(state_slice) = self.agg_state_li.get_mut(base..base + agg_cnt) else {
            return Ok(IntFoldOutcome::Fallback);
          };
          state_slice
        }
      };
      for (state, lane) in state_slice.iter_mut().zip(agg_lane_li.iter()) {
        let delta = lane.feed(state, phys);
        self.entry_byte = self.entry_byte.saturating_add(delta);
      }
      if self.byte() > work_mem || ctx.mem_pressure().should_spill() {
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
    let Some(agg_ty_slice) = out_ty.get(group_col_li.len()..) else {
      return Err(Error::RowWidth);
    };
    let agg_cnt = self.agg_cnt;
    let non_null_len = self.key_li.len();
    for offset in 0..row_cnt {
      ctx.tick(offset)?;
      let g_idx = cursor + offset;
      let (key_opt, state_slice): (Option<u64>, &[AggState]) = if g_idx < non_null_len {
        let base = g_idx * agg_cnt;
        let Some(state_slice) = self.agg_state_li.get(base..base + agg_cnt) else {
          return Err(Error::RowWidth);
        };
        (Some(self.key_li[g_idx]), state_slice)
      } else {
        let Some(state_slice) = self.null_agg_li.as_deref() else {
          return Err(Error::RowWidth);
        };
        (None, state_slice)
      };
      for (out_col, col) in group_col_li.iter().enumerate() {
        let datum = if *col == self.group_col
          && let Some(v) = key_opt
        {
          self.key_kind.to_datum(v)?
        } else {
          Datum::Null
        };
        chunk.push_cell(out_col, datum)?;
      }
      for (agg_index, agg) in agg_li.iter().enumerate() {
        let ty = agg_ty_slice
          .get(agg_index)
          .copied()
          .ok_or(Error::RowWidth)?;
        let value = match state_slice.get(agg_index) {
          Some(slot) => {
            slot.finalize_typed(agg.func, ty, &agg.order_li, agg.within_group_dir, ctx)?
          }
          None => OwnedDatum::Null,
        };
        chunk.push_cell(
          group_col_li.len().saturating_add(agg_index),
          value.as_datum(),
        )?;
      }
    }
    chunk.finish_row_cnt(row_cnt);
    Ok(chunk)
  }

  /// Converts accumulated state into the generic [`GroupValueLi`] for spilling.
  pub(crate) fn into_group_value_li(self) -> Result<GroupValueLi> {
    let mut out = Vec::with_capacity(self.group_len());
    let mut iter = self.agg_state_li.into_iter();
    for key in self.key_li {
      let key_val = self.key_kind.to_owned_datum(key)?;
      let mut state_li = Vec::with_capacity(self.agg_cnt);
      for _ in 0..self.agg_cnt {
        if let Some(state) = iter.next() {
          state_li.push(state);
        }
      }
      out.push((vec![key_val], GroupState::from_state_li(state_li)));
    }
    if let Some(state_li) = self.null_agg_li {
      out.push((vec![OwnedDatum::Null], GroupState::from_state_li(state_li)));
    }
    Ok(out)
  }

  /// Converts accumulated state into a generic [`GroupTable`] on lane fallback.
  pub(crate) fn into_group_table(self) -> Result<GroupTable> {
    let group_li = self.into_group_value_li()?;
    let mut table = GroupTable::with_capacity(group_li.len());
    let mut key_buf: SmallVec<[u8; 32]> = SmallVec::new();
    let mut raw_buf: SmallVec<[u8; 64]> = SmallVec::new();
    for (key_vec, state) in group_li {
      if let [key_owned] = key_vec.as_slice() {
        let col_slice = [key_owned.as_datum()];
        encode_group_key_into_small(&col_slice, &[0], &mut key_buf, &mut raw_buf)?;
        let index = table.group_li.len();
        table.map.insert(key_buf.clone(), index);
      }
      table.push_group(key_vec, state);
    }
    Ok(table)
  }
}

impl AggState {
  /// Returns mutable numeric state parts shared by `SUM` and `AVG`.
  #[inline]
  fn sum_parts_mut(
    &mut self,
  ) -> Option<(
    &mut i128,
    &mut Option<SumDecimal>,
    &mut f64,
    &mut SumMode,
    &mut u64,
  )> {
    match self {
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
      } => Some((int, dec, float, mode, cnt)),
      _ => None,
    }
  }

  /// Direct primitive `i128` accumulation for `SUM`/`AVG`.
  ///
  /// Returns the heap byte delta when an inline decimal spills to `BigDecimal`.
  #[inline]
  pub(crate) fn feed_sum_i128_fast(&mut self, raw: i128) -> usize {
    let Some((int, dec, float, mode, cnt)) = self.sum_parts_mut() else {
      return 0;
    };
    let delta = sum_add_int(int, dec, float, mode, raw);
    *cnt = cnt.saturating_add(1);
    delta
  }

  /// Direct primitive `f64` accumulation for `SUM`/`AVG`.
  #[inline]
  pub(crate) fn feed_sum_f64_fast(&mut self, raw: f64) {
    let Some((int, dec, float, mode, cnt)) = self.sum_parts_mut() else {
      return;
    };
    sum_add_f64(int, dec.as_ref(), float, mode, raw);
    *cnt = cnt.saturating_add(1);
  }

  /// Direct inline decimal accumulation for `SUM`/`AVG`.
  ///
  /// Returns the heap byte delta when an inline decimal spills to `BigDecimal`.
  #[inline]
  pub(crate) fn feed_sum_dec_small_fast(&mut self, coef: i128, scale: i16) -> usize {
    let Some((int, dec, float, mode, cnt)) = self.sum_parts_mut() else {
      return 0;
    };
    let delta = sum_add_small(int, dec, float, mode, coef, scale);
    *cnt = cnt.saturating_add(1);
    delta
  }

  /// Direct primitive accumulation for `MIN`/`MAX` over fixed-width scalar lanes.
  #[inline]
  pub(crate) fn feed_extreme_fast<T: Copy + Ord>(
    &mut self,
    val: T,
    extract: fn(&OwnedDatum) -> Option<T>,
    wrap: fn(T) -> OwnedDatum,
  ) {
    let (slot, is_min) = match self {
      Self::Min(slot) => (slot, true),
      Self::Max(slot) => (slot, false),
      _ => return,
    };
    let replace = match slot.as_ref().and_then(extract) {
      None => true,
      Some(cur) => {
        if is_min {
          val < cur
        } else {
          val > cur
        }
      }
    };
    if replace {
      *slot = Some(wrap(val));
    }
  }
}
