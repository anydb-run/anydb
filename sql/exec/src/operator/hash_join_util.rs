/// Materializes one owning row only for an expression that cannot read lanes.
fn owned_row(chunk: &DataChunk, row: usize) -> Result<DataRow> {
  let mut out = Vec::with_capacity(chunk.col_len());
  for col in 0..chunk.col_len() {
    out.push(chunk.owned(row, col).ok_or(Error::RowWidth)?);
  }
  Ok(out)
}

/// Retained bytes of one build chunk payload plus its structural header.
fn chunk_retained_byte(chunk: &DataChunk) -> usize {
  chunk.byte_len().saturating_add(size_of::<DataChunk>())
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

/// Whether a key type belongs to the exact integer hash domain.
fn is_integer_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Bool
      | SqlType::Int1
      | SqlType::Int2
      | SqlType::Int4
      | SqlType::Int8
      | SqlType::Int128
      | SqlType::Uint1
      | SqlType::Uint2
      | SqlType::Uint4
      | SqlType::Uint8
      | SqlType::Uint128
      | SqlType::Oid
  )
}

/// Hashes one encoded key with the same hasher the runtime filter uses.
fn hash_key_bytes(raw: &[u8]) -> u64 {
  use core::hash::Hasher as _;
  let mut hasher = IHasher::new();
  hasher.write(raw);
  hasher.finish()
}

/// SplitMix64 finalizer for direct integer hashing without byte encoding.
#[inline]
const fn mix_u64(mut value: u64) -> u64 {
  value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
  value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
  value ^ (value >> 31)
}

/// Directly hashes one integer-domain datum without `SmallVec` byte encoding.
///
/// Signed and unsigned integers sharing the same numeric value produce the
/// exact same hash; unsigned 128-bit values above `i128::MAX` use a distinct
/// domain tag so they never collide with negative signed values.
#[inline]
fn direct_int_hash(value: Datum<'_>) -> Option<u64> {
  let (tag, bits) = match value {
    Datum::Null => return None,
    Datum::Bool(val) => (0_u64, i128::from(val) as u128),
    Datum::Int1(val) => (0_u64, i128::from(val) as u128),
    Datum::Int2(val) => (0_u64, i128::from(val) as u128),
    Datum::Int4(val) => (0_u64, i128::from(val) as u128),
    Datum::Int8(val) => (0_u64, i128::from(val) as u128),
    Datum::Int128(val) => (0_u64, val.get() as u128),
    Datum::Uint1(val) => (0_u64, u128::from(val)),
    Datum::Uint2(val) => (0_u64, u128::from(val)),
    Datum::Uint4(val) => (0_u64, u128::from(val)),
    Datum::Uint8(val) => (0_u64, u128::from(val)),
    Datum::Oid(val) => (0_u64, u128::from(val)),
    Datum::Uint128(val) => {
      let raw = val.get();
      if i128::try_from(raw).is_ok() {
        (0_u64, raw)
      } else {
        (1_u64, raw)
      }
    }
    _ => return None,
  };
  let lo = bits as u64;
  let hi = (bits >> 64) as u64;
  if hi == 0 && tag == 0 {
    return Some(mix_u64(lo));
  }
  Some(mix_u64(lo ^ mix_u64(hi ^ tag.rotate_left(32))))
}

/// Whether every join key is a plain column without evaluation.
fn key_li_is_col(key_li: &[ScalarExpr]) -> bool {
  key_li.iter().all(|key| matches!(key, ScalarExpr::Col(_)))
}

/// Marks every build column read by a join key expression.
///
/// Returns `false` when the expression shape needs the full build row layout,
/// which disables build column projection.
fn mark_key_build_col(key: &ScalarExpr, mark: &mut [bool]) -> bool {
  match key {
    ScalarExpr::Const(_) => true,
    ScalarExpr::Col(col) => match mark.get_mut(*col) {
      Some(slot) => {
        *slot = true;
        true
      }
      None => false,
    },
    _ => false,
  }
}

/// Marks every build column read by a residual predicate.
///
/// The predicate evaluates on `probe || build`, so build slots start at
/// `probe_width`. Returns `false` when the expression cannot be inspected and
/// the caller must keep every build column.
fn mark_pred_build_col(probe_width: usize, pred: &Predicate, mark: &mut [bool]) -> bool {
  match pred {
    Predicate::Always(_) => true,
    Predicate::IsNull(expr) | Predicate::IsNotNull(expr) => {
      mark_expr_build_col(probe_width, expr, mark)
    }
    Predicate::Eq(left, right)
    | Predicate::Ne(left, right)
    | Predicate::Lt(left, right)
    | Predicate::Le(left, right)
    | Predicate::Gt(left, right)
    | Predicate::Ge(left, right) => {
      mark_expr_build_col(probe_width, left, mark) && mark_expr_build_col(probe_width, right, mark)
    }
    Predicate::In { expr, value_li, .. } => {
      mark_expr_build_col(probe_width, expr, mark)
        && value_li
          .iter()
          .all(|value| mark_expr_build_col(probe_width, value, mark))
    }
    Predicate::And(pred_li) | Predicate::Or(pred_li) => pred_li
      .iter()
      .all(|pred| mark_pred_build_col(probe_width, pred, mark)),
    Predicate::Not(pred) => mark_pred_build_col(probe_width, pred, mark),
    Predicate::Bound(expr) => mark_expr_build_col(probe_width, expr, mark),
  }
}

/// Marks every build column read by one residual scalar expression.
fn mark_expr_build_col(probe_width: usize, expr: &ScalarExpr, mark: &mut [bool]) -> bool {
  match expr {
    ScalarExpr::Const(_) => true,
    ScalarExpr::Col(col) => {
      if *col < probe_width {
        return true;
      }
      match mark.get_mut(*col - probe_width) {
        Some(slot) => {
          *slot = true;
          true
        }
        None => false,
      }
    }
    ScalarExpr::Bound(bound) => {
      let plan = PlanIr::as_ref(&bound.plan);
      mark_plan_expr_build_col(&plan, bound.expr, probe_width, mark)
    }
    ScalarExpr::ColOffset { .. } | ScalarExpr::LaneBound(_) | ScalarExpr::Unnest(_) => false,
  }
}

/// Marks build columns of a bound plan expression evaluated on `probe || build`.
fn mark_plan_expr_build_col(
  plan: &anydb_plan::PlanRef<'_>,
  root: ExprId,
  probe_width: usize,
  mark: &mut [bool],
) -> bool {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr.node(id) else {
      return false;
    };
    match node {
      ExprNode::Column(col) => {
        let col = *col as usize;
        if col >= probe_width {
          match mark.get_mut(col - probe_width) {
            Some(slot) => *slot = true,
            None => return false,
          }
        }
      }
      ExprNode::Param(slot) => {
        if matches!(plan.slot_li.get(*slot as usize), Some(Slot::Subquery(_))) {
          return false;
        }
      }
      ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
        stack.push(*arg);
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        stack.push(*left);
        stack.push(*right);
      }
      ExprNode::Case { when_li, default } => {
        stack.push(*default);
        if let Some(args) = plan.expr.arg_slice(when_li.clone()) {
          stack.extend_from_slice(args);
        }
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        if let Some(args) = plan.expr.arg_slice(range.clone()) {
          stack.extend_from_slice(args);
        }
      }
      ExprNode::Null
      | ExprNode::Bool(_)
      | ExprNode::Int1(_)
      | ExprNode::Uint1(_)
      | ExprNode::Int2(_)
      | ExprNode::Uint2(_)
      | ExprNode::Int4(_)
      | ExprNode::Uint4(_)
      | ExprNode::Int8(_)
      | ExprNode::Uint8(_)
      | ExprNode::Int128(_)
      | ExprNode::Uint128(_)
      | ExprNode::Float4(_)
      | ExprNode::Float8(_)
      | ExprNode::Text(_)
      | ExprNode::Bytea(_)
      | ExprNode::Uuid(_)
      | ExprNode::SqlUdf(_) => {}
    }
  }
  true
}

/// Join-key equality on borrowed lanes with a same-type fast path.
///
/// Text, integer, timestamp and numeric keys compare without owning a copy;
/// mixed widths and rare compound types fall back to [`cmp_datum`] so SQL
/// numeric normalization stays exact.
fn datum_eq(left: Datum<'_>, right: Datum<'_>) -> bool {
  match (left, right) {
    (Datum::Null, _) | (_, Datum::Null) => false,
    (Datum::Bool(left), Datum::Bool(right)) => left == right,
    (Datum::Int1(left), Datum::Int1(right)) => left == right,
    (Datum::Int2(left), Datum::Int2(right)) => left == right,
    (Datum::Int4(left), Datum::Int4(right)) => left == right,
    (Datum::Int8(left), Datum::Int8(right)) => left == right,
    (Datum::Uint1(left), Datum::Uint1(right)) => left == right,
    (Datum::Uint2(left), Datum::Uint2(right)) => left == right,
    (Datum::Uint4(left), Datum::Uint4(right)) => left == right,
    (Datum::Uint8(left), Datum::Uint8(right)) => left == right,
    (Datum::Int128(left), Datum::Int128(right)) => left.get() == right.get(),
    (Datum::Uint128(left), Datum::Uint128(right)) => left.get() == right.get(),
    (Datum::Float4(left), Datum::Float4(right)) => {
      left == right || (left.is_nan() && right.is_nan())
    }
    (Datum::Float8(left), Datum::Float8(right)) => {
      left == right || (left.is_nan() && right.is_nan())
    }
    (Datum::Text(left), Datum::Text(right)) => left == right,
    (Datum::Bytea(left), Datum::Bytea(right)) => left == right,
    (Datum::Uuid(left), Datum::Uuid(right)) => left == right,
    (Datum::Timestamp(left), Datum::Timestamp(right)) => left == right,
    (Datum::Date(left), Datum::Date(right)) => left == right,
    (Datum::Time(left), Datum::Time(right)) => left == right,
    (Datum::Oid(left), Datum::Oid(right)) => left == right,
    (Datum::Numeric(left), Datum::Numeric(right)) => left.cmp(right) == Ordering::Equal,
    (left, right) => cmp_datum(&left.into_owned(), &right.into_owned()) == Ordering::Equal,
  }
}

/// Resolves one logical build row index against the optional sparse selection.
#[inline]
fn resolve_build_phys(sel_li: Option<&[u32]>, logical_row: usize) -> Result<usize> {
  match sel_li {
    None => Ok(logical_row),
    Some(sel) => sel
      .get(logical_row)
      .map(|&phys| phys as usize)
      .ok_or(Error::RowWidth),
  }
}

/// Checks whether an integer column slice fits losslessly inside signed `i64`.
#[inline]
const fn int_slice_fits_i64(slice: IntSlice<'_>) -> bool {
  !matches!(slice, IntSlice::Uint8(..))
}

/// Reads one physical integer cell as `Option<i64>` without boxing a `Datum`.
#[inline]
fn int_slice_i64(slice: IntSlice<'_>, phys: usize) -> Result<Option<i64>> {
  let check_null = |words: Option<&[u64]>| {
    words.is_some_and(|w| {
      w.get(phys / 64)
        .is_some_and(|word| word & (1_u64 << (phys % 64)) != 0)
    })
  };
  match slice {
    IntSlice::Int1(s, w) => {
      if check_null(w) {
        return Ok(None);
      }
      Ok(Some(i64::from(*s.get(phys).ok_or(Error::RowWidth)?)))
    }
    IntSlice::Int2(s, w) => {
      if check_null(w) {
        return Ok(None);
      }
      Ok(Some(i64::from(*s.get(phys).ok_or(Error::RowWidth)?)))
    }
    IntSlice::Int4(s, w) => {
      if check_null(w) {
        return Ok(None);
      }
      Ok(Some(i64::from(*s.get(phys).ok_or(Error::RowWidth)?)))
    }
    IntSlice::Int8(s, w) => {
      if check_null(w) {
        return Ok(None);
      }
      Ok(Some(*s.get(phys).ok_or(Error::RowWidth)?))
    }
    IntSlice::Uint1(s, w) => {
      if check_null(w) {
        return Ok(None);
      }
      Ok(Some(i64::from(*s.get(phys).ok_or(Error::RowWidth)?)))
    }
    IntSlice::Uint2(s, w) => {
      if check_null(w) {
        return Ok(None);
      }
      Ok(Some(i64::from(*s.get(phys).ok_or(Error::RowWidth)?)))
    }
    IntSlice::Uint4(s, w) => {
      if check_null(w) {
        return Ok(None);
      }
      Ok(Some(i64::from(*s.get(phys).ok_or(Error::RowWidth)?)))
    }
    IntSlice::Uint8(..) => Err(Error::RowWidth),
  }
}

/// Contiguous flattened integer build keys aligned 1-to-1 with `build_handle_li`.
///
/// Reduces single/dual-integer probe chain walks from 6 pointer hops down to
/// direct array indexing with zero per-probe-chunk heap allocation.
#[derive(Default)]
enum FlatBuildKeys {
  #[default]
  None,
  SingleI64(Vec<i64>),
  DualI64(Vec<(i64, i64)>),
}

impl FlatBuildKeys {
  fn clear(&mut self) {
    *self = Self::None;
  }

  fn build(
    build_chunk_li: &[DataChunk],
    build_key_li: &[ScalarExpr],
    row_cnt: usize,
    available: usize,
  ) -> Self {
    let Some(first) = build_chunk_li.first() else {
      return Self::None;
    };
    let width = match build_key_li.len() {
      1 => size_of::<i64>(),
      2 => size_of::<(i64, i64)>(),
      _ => return Self::None,
    };
    if row_cnt == 0 || row_cnt > available / width {
      return Self::None;
    }
    if !build_key_li.iter().all(|key| {
      matches!(key, ScalarExpr::Col(col)
        if first.lane(*col).and_then(IntSlice::from_lane).is_some_and(int_slice_fits_i64))
    }) {
      return Self::None;
    }
    match build_key_li {
      [ScalarExpr::Col(b0)] => {
        let mut out = Vec::with_capacity(row_cnt);
        for chunk in build_chunk_li {
          let Some(slice) = chunk.lane(*b0).and_then(IntSlice::from_lane) else {
            return Self::None;
          };
          if !int_slice_fits_i64(slice) {
            return Self::None;
          }
          let sel = chunk.sel_row_li();
          for row in 0..chunk.row_len() {
            let Ok(phys) = resolve_build_phys(sel, row) else {
              return Self::None;
            };
            match int_slice_i64(slice, phys) {
              Ok(Some(v)) => out.push(v),
              Ok(None) => out.push(0),
              Err(_) => return Self::None,
            }
          }
        }
        Self::SingleI64(out)
      }
      [ScalarExpr::Col(b0), ScalarExpr::Col(b1)] => {
        let mut out = Vec::with_capacity(row_cnt);
        for chunk in build_chunk_li {
          let (Some(s0), Some(s1)) = (
            chunk.lane(*b0).and_then(IntSlice::from_lane),
            chunk.lane(*b1).and_then(IntSlice::from_lane),
          ) else {
            return Self::None;
          };
          if !int_slice_fits_i64(s0) || !int_slice_fits_i64(s1) {
            return Self::None;
          }
          let sel = chunk.sel_row_li();
          for row in 0..chunk.row_len() {
            let Ok(phys) = resolve_build_phys(sel, row) else {
              return Self::None;
            };
            match (int_slice_i64(s0, phys), int_slice_i64(s1, phys)) {
              (Ok(Some(v0)), Ok(Some(v1))) => out.push((v0, v1)),
              (Ok(_), Ok(_)) => out.push((0, 0)),
              _ => return Self::None,
            }
          }
        }
        Self::DualI64(out)
      }
      _ => Self::None,
    }
  }

  fn byte(&self) -> usize {
    match self {
      Self::None => 0,
      Self::SingleI64(v) => v.capacity().saturating_mul(size_of::<i64>()),
      Self::DualI64(v) => v.capacity().saturating_mul(size_of::<(i64, i64)>()),
    }
  }
}

/// Pre-resolved zero-`Datum` integer key matching strategy.
enum ColKeyMatchKind<'a> {
  FlatSingleInt {
    probe: IntSlice<'a>,
    build_k: &'a [i64],
  },
  FlatDualInt {
    probe0: IntSlice<'a>,
    probe1: IntSlice<'a>,
    build_k2: &'a [(i64, i64)],
  },
  SingleInt {
    probe: IntSlice<'a>,
    build_li: Vec<Option<IntSlice<'a>>>,
  },
  DualInt {
    probe0: IntSlice<'a>,
    probe1: IntSlice<'a>,
    build0_li: Vec<Option<IntSlice<'a>>>,
    build1_li: Vec<Option<IntSlice<'a>>>,
  },
  General,
}

/// Pre-resolved zero-`Datum` integer key matcher hoisted outside the chain loop.
struct ColKeyMatcher<'a> {
  probe_chunk: &'a DataChunk,
  key_pair_li: &'a [(usize, usize)],
  kind: ColKeyMatchKind<'a>,
}

impl<'a> ColKeyMatcher<'a> {
  fn new(
    probe_chunk: &'a DataChunk,
    build_chunk_li: &'a [DataChunk],
    key_pair_li: &'a [(usize, usize)],
    flat_keys: &'a FlatBuildKeys,
  ) -> Self {
    let kind = match (key_pair_li, flat_keys) {
      ([(probe_col, _)], FlatBuildKeys::SingleI64(build_k)) => probe_chunk
        .lane(*probe_col)
        .and_then(IntSlice::from_lane)
        .filter(|s| int_slice_fits_i64(*s))
        .map_or(ColKeyMatchKind::General, |probe| ColKeyMatchKind::FlatSingleInt {
          probe,
          build_k,
        }),
      ([(p0, _), (p1, _)], FlatBuildKeys::DualI64(build_k2)) => match (
        probe_chunk
          .lane(*p0)
          .and_then(IntSlice::from_lane)
          .filter(|s| int_slice_fits_i64(*s)),
        probe_chunk
          .lane(*p1)
          .and_then(IntSlice::from_lane)
          .filter(|s| int_slice_fits_i64(*s)),
      ) {
        (Some(probe0), Some(probe1)) => ColKeyMatchKind::FlatDualInt {
          probe0,
          probe1,
          build_k2,
        },
        _ => ColKeyMatchKind::General,
      },
      ([(probe_col, build_col)], _) => probe_chunk
        .lane(*probe_col)
        .and_then(IntSlice::from_lane)
        .map_or(ColKeyMatchKind::General, |probe| {
          let build_li = build_chunk_li
            .iter()
            .map(|chunk| chunk.lane(*build_col).and_then(IntSlice::from_lane))
            .collect();
          ColKeyMatchKind::SingleInt { probe, build_li }
        }),
      ([(p0, b0), (p1, b1)], _) => match (
        probe_chunk.lane(*p0).and_then(IntSlice::from_lane),
        probe_chunk.lane(*p1).and_then(IntSlice::from_lane),
      ) {
        (Some(probe0), Some(probe1)) => {
          let build0_li = build_chunk_li
            .iter()
            .map(|chunk| chunk.lane(*b0).and_then(IntSlice::from_lane))
            .collect();
          let build1_li = build_chunk_li
            .iter()
            .map(|chunk| chunk.lane(*b1).and_then(IntSlice::from_lane))
            .collect();
          ColKeyMatchKind::DualInt {
            probe0,
            probe1,
            build0_li,
            build1_li,
          }
        }
        _ => ColKeyMatchKind::General,
      },
      _ => ColKeyMatchKind::General,
    };
    Self {
      probe_chunk,
      key_pair_li,
      kind,
    }
  }

  /// Fast flattened equality check requiring zero `build_handle_li` / `build_chunk_li` reads.
  #[inline]
  fn try_eq_flat(&self, probe_phys: usize, build_idx: usize) -> Result<Option<bool>> {
    match &self.kind {
      ColKeyMatchKind::FlatSingleInt { probe, build_k } => {
        let bk = build_k[build_idx];
        let Some(pk) = int_slice_i64(*probe, probe_phys)? else {
          return Ok(Some(false));
        };
        Ok(Some(pk == bk))
      }
      ColKeyMatchKind::FlatDualInt {
        probe0,
        probe1,
        build_k2,
      } => {
        let (b0, b1) = build_k2[build_idx];
        let (Some(p0), Some(p1)) = (
          int_slice_i64(*probe0, probe_phys)?,
          int_slice_i64(*probe1, probe_phys)?,
        ) else {
          return Ok(Some(false));
        };
        Ok(Some(p0 == b0 && p1 == b1))
      }
      _ => Ok(None),
    }
  }

  /// Resolve one linked candidate using the same key path for both probe loops.
  #[inline]
  fn matching_handle(
    &self,
    probe_row: usize,
    probe_phys: usize,
    index: usize,
    handles: &[RowHandle],
    chunks: &[DataChunk],
  ) -> Result<Option<RowHandle>> {
    match self.try_eq_flat(probe_phys, index)? {
      Some(false) => Ok(None),
      Some(true) => Ok(Some(handles[index])),
      None => {
        let handle = handles[index];
        let chunk = handle.chunk as usize;
        Ok(
          self
            .eq_row(
              probe_row,
              probe_phys,
              chunk,
              &chunks[chunk],
              handle.row as usize,
            )?
            .then_some(handle),
        )
      }
    }
  }

  #[inline]
  fn eq_row(
    &self,
    probe_row: usize,
    probe_phys: usize,
    build_chunk_idx: usize,
    build_chunk: &DataChunk,
    build_row: usize,
  ) -> Result<bool> {
    match &self.kind {
      ColKeyMatchKind::FlatSingleInt { .. } | ColKeyMatchKind::FlatDualInt { .. } => {}
      ColKeyMatchKind::SingleInt { probe, build_li } => {
        if let Some(Some(build)) = build_li.get(build_chunk_idx) {
          let build_phys = resolve_build_phys(build_chunk.sel_row_li(), build_row)?;
          return probe.eq_at(probe_phys, *build, build_phys);
        }
      }
      ColKeyMatchKind::DualInt {
        probe0,
        probe1,
        build0_li,
        build1_li,
      } => {
        if let (Some(Some(build0)), Some(Some(build1))) = (
          build0_li.get(build_chunk_idx),
          build1_li.get(build_chunk_idx),
        ) {
          let build_phys = resolve_build_phys(build_chunk.sel_row_li(), build_row)?;
          return Ok(
            probe0.eq_at(probe_phys, *build0, build_phys)?
              && probe1.eq_at(probe_phys, *build1, build_phys)?,
          );
        }
      }
      ColKeyMatchKind::General => {}
    }
    for &(probe_col, build_col) in self.key_pair_li {
      let left = self
        .probe_chunk
        .datum(probe_row, probe_col)
        .ok_or(Error::RowWidth)?;
      let right = build_chunk
        .datum(build_row, build_col)
        .ok_or(Error::RowWidth)?;
      if !datum_eq(left, right) {
        return Ok(false);
      }
    }
    Ok(true)
  }
}

/// Computes `may_contain_opt_slice` into stack buffer (or heap fallback) for
/// `hash_li[base..row_cnt]`.
fn probe_rf_slice<'a>(
  filter: &RuntimeFilter,
  hash_li: &[Option<u64>],
  base: usize,
  row_cnt: usize,
  buf: &'a mut [bool; DEFAULT_CHUNK_ROW_CNT],
  vec: &'a mut Vec<bool>,
) -> Option<&'a [bool]> {
  if !filter.is_enabled() {
    return None;
  }
  let rf_hashes = &hash_li[base..row_cnt];
  if rf_hashes.len() <= buf.len() {
    filter.may_contain_opt_slice(rf_hashes, &mut buf[..rf_hashes.len()]);
    Some(&buf[..rf_hashes.len()])
  } else {
    vec.resize(rf_hashes.len(), true);
    filter.may_contain_opt_slice(rf_hashes, vec);
    Some(vec.as_slice())
  }
}

impl<B: ExecBackend> HashJoinExec<B> {
  /// Share the work-memory limit between the hash table and optional flat keys.
  fn prepare_flat_keys(&mut self) {
    self.flat_build_keys = FlatBuildKeys::build(
      &self.build_chunk_li,
      &self.build_key_li,
      self.build_handle_li.len(),
      self.work_mem.saturating_sub(self.resident_build_byte()),
    );
  }

  /// Retained build-side bytes from resident chunks, handles, hash chains and
  /// match metadata, maintained in `O(1)` from vector capacities.
  fn resident_build_byte(&self) -> usize {
    self
      .build_byte
      .saturating_add(
        self
          .build_handle_li
          .capacity()
          .saturating_mul(size_of::<RowHandle>()),
      )
      .saturating_add(
        self
          .build_chunk_li
          .capacity()
          .saturating_mul(size_of::<DataChunk>()),
      )
      .saturating_add(self.bucket.byte())
      .saturating_add(self.flat_build_keys.byte())
      .saturating_add(self.matched.capacity())
      .saturating_add(
        self
          .null_build_idx_li
          .capacity()
          .saturating_mul(size_of::<u32>()),
      )
  }

  /// Conservative resident peak after absorbing `chunk`, including capacity
  /// growth and the transient old/new hash-table arrays during a grow.
  fn projected_absorb_peak_byte(&self, chunk: &DataChunk) -> usize {
    let row_cnt = chunk.row_len();
    let handle_cap = grown_vec_cap(
      self.build_handle_li.capacity(),
      self.build_handle_li.len(),
      row_cnt,
    );
    let chunk_cap = grown_vec_cap(self.build_chunk_li.capacity(), self.build_chunk_li.len(), 1);
    let matched_cap = if self.kind.tracks_build_matches() {
      grown_vec_cap(self.matched.capacity(), self.matched.len(), row_cnt)
    } else {
      self.matched.capacity()
    };
    let null_cap = grown_vec_cap(
      self.null_build_idx_li.capacity(),
      self.null_build_idx_li.len(),
      row_cnt,
    );
    self
      .build_byte
      .saturating_add(chunk_retained_byte(chunk))
      .saturating_add(handle_cap.saturating_mul(size_of::<RowHandle>()))
      .saturating_add(chunk_cap.saturating_mul(size_of::<DataChunk>()))
      .saturating_add(self.bucket.peak_after_push_byte(row_cnt))
      .saturating_add(matched_cap)
      .saturating_add(null_cap.saturating_mul(size_of::<u32>()))
  }
}
