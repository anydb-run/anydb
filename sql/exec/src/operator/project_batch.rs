/// Collects input column indices referenced by `item`.
///
/// Returns `false` when the expression may read arbitrary columns or uses a
/// mapping table that prevents static column enumeration.
fn collect_item_used_cols(item: &ScalarExpr, out: &mut Vec<usize>) -> bool {
  match item {
    ScalarExpr::Col(col) => {
      if !out.contains(col) {
        out.push(*col);
      }
      true
    }
    ScalarExpr::Bound(bound) => {
      if bound.slot.col_map.is_some()
        || !bound.slot.outer_li.is_empty()
        || !bound.slot.subquery_li.is_empty()
        || bound.slot.outer_shared.is_some()
        || bound.slot.subquery_shared.is_some()
      {
        return false;
      }
      let plan_ref = PlanIr::as_ref(&bound.plan);
      let mut stack = vec![bound.expr];
      while let Some(id) = stack.pop() {
        let Some(node) = plan_ref.expr.node(id) else {
          return false;
        };
        if let ExprNode::Column(col) = node {
          let col = *col as usize;
          if !out.contains(&col) {
            out.push(col);
          }
        }
        plan_ref.expr.for_each_child(node, |child| stack.push(child));
      }
      true
    }
    _ => false,
  }
}

/// Checks whether bit `row` is set (`1`) inside a packed word bitmap.
#[inline]
fn bit_is_set(words: &[u64], row: usize) -> bool {
  words
    .get(row / 64)
    .is_some_and(|w| w & (1_u64 << (row % 64)) != 0)
}

/// Scatters a dense logical fixed-width slice into a physical-length lane.
fn scatter_fixed<T: Copy + Default>(
  src: &[T],
  src_null: &[u64],
  physical_row_cnt: usize,
  sel_row_li: &[u32],
) -> (Vec<T>, Vec<u64>) {
  let mut dst = vec![T::default(); physical_row_cnt];
  let words = physical_row_cnt.div_ceil(64);
  let mut dst_null = vec![u64::MAX; words];
  for (logical, &phys) in sel_row_li.iter().enumerate() {
    let p = phys as usize;
    if p < physical_row_cnt && !bit_is_set(src_null, logical) {
      if let (Some(slot), Some(&val)) = (dst.get_mut(p), src.get(logical)) {
        *slot = val;
      }
      if let Some(word) = dst_null.get_mut(p / 64) {
        *word &= !(1_u64 << (p % 64));
      }
    }
  }
  let tail = physical_row_cnt % 64;
  if tail != 0
    && let Some(last) = dst_null.last_mut()
  {
    *last &= (1_u64 << tail) - 1;
  }
  (dst, dst_null)
}

/// Converts a [`BatchCol`] directly into a [`ColumnVec`], scattering sparsely
/// when `sel_row_li` is present and recycling buffers on type mismatch.
fn batch_col_to_lane(
  col: BatchCol,
  ty: SqlType,
  physical_row_cnt: usize,
  sel_row_li: Option<&[u32]>,
  scratch: &mut BatchScratch,
) -> Option<ColumnVec> {
  match (col, ty) {
    (BatchCol::Int4 { val_li, null_li }, SqlType::Int4) => match sel_row_li {
      None => Some(ColumnVec::from_i32_parts(ty, val_li, null_li)),
      Some(sel) => {
        let (v, n) = scatter_fixed(&val_li, &null_li, physical_row_cnt, sel);
        BatchCol::Int4 { val_li, null_li }.recycle(scratch);
        Some(ColumnVec::from_i32_parts(ty, v, n))
      }
    },
    (BatchCol::Int8 { val_li, null_li }, SqlType::Int8) => match sel_row_li {
      None => Some(ColumnVec::from_i64_parts(ty, val_li, null_li)),
      Some(sel) => {
        let (v, n) = scatter_fixed(&val_li, &null_li, physical_row_cnt, sel);
        BatchCol::Int8 { val_li, null_li }.recycle(scratch);
        Some(ColumnVec::from_i64_parts(ty, v, n))
      }
    },
    (BatchCol::Float4 { val_li, null_li }, SqlType::Float4) => match sel_row_li {
      None => Some(ColumnVec::from_f32_parts(ty, val_li, null_li)),
      Some(sel) => {
        let (v, n) = scatter_fixed(&val_li, &null_li, physical_row_cnt, sel);
        BatchCol::Float4 { val_li, null_li }.recycle(scratch);
        Some(ColumnVec::from_f32_parts(ty, v, n))
      }
    },
    (BatchCol::Float8 { val_li, null_li }, SqlType::Float8) => match sel_row_li {
      None => Some(ColumnVec::from_f64_parts(ty, val_li, null_li)),
      Some(sel) => {
        let (v, n) = scatter_fixed(&val_li, &null_li, physical_row_cnt, sel);
        BatchCol::Float8 { val_li, null_li }.recycle(scratch);
        Some(ColumnVec::from_f64_parts(ty, v, n))
      }
    },
    (BatchCol::Date { val_li, null_li }, SqlType::Date) => match sel_row_li {
      None => Some(ColumnVec::from_date_parts(ty, val_li, null_li)),
      Some(sel) => {
        let (v, n) = scatter_fixed(&val_li, &null_li, physical_row_cnt, sel);
        BatchCol::Date { val_li, null_li }.recycle(scratch);
        Some(ColumnVec::from_date_parts(ty, v, n))
      }
    },
    (
      BatchCol::Dec64 {
        val_li,
        scale,
        null_li,
      },
      SqlType::Numeric,
    ) => match sel_row_li {
      None => Some(ColumnVec::from_dec64_parts(ty, val_li, scale, null_li)),
      Some(sel) => {
        let (v, n) = scatter_fixed(&val_li, &null_li, physical_row_cnt, sel);
        BatchCol::Dec64 {
          val_li,
          scale,
          null_li,
        }
        .recycle(scratch);
        Some(ColumnVec::from_dec64_parts(ty, v, scale, n))
      }
    },
    (
      BatchCol::Dec128 {
        val_li,
        scale,
        null_li,
      },
      SqlType::Numeric,
    ) => match sel_row_li {
      None => Some(ColumnVec::from_dec128_parts(ty, val_li, scale, null_li)),
      Some(sel) => {
        let (v, n) = scatter_fixed(&val_li, &null_li, physical_row_cnt, sel);
        BatchCol::Dec128 {
          val_li,
          scale,
          null_li,
        }
        .recycle(scratch);
        Some(ColumnVec::from_dec128_parts(ty, v, scale, n))
      }
    },
    (
      BatchCol::Bool {
        bit_li,
        null_li,
        len,
      },
      SqlType::Bool,
    ) => match sel_row_li {
      None => Some(ColumnVec::from_bool_parts(ty, bit_li, len, null_li)),
      Some(sel) => {
        let words = physical_row_cnt.div_ceil(64);
        let mut dst_bits = vec![0_u64; words];
        let mut dst_null = vec![u64::MAX; words];
        for (logical, &phys) in sel.iter().enumerate() {
          let p = phys as usize;
          if p < physical_row_cnt && !bit_is_set(&null_li, logical) {
            if bit_is_set(&bit_li, logical)
              && let Some(word) = dst_bits.get_mut(p / 64)
            {
              *word |= 1_u64 << (p % 64);
            }
            if let Some(word) = dst_null.get_mut(p / 64) {
              *word &= !(1_u64 << (p % 64));
            }
          }
        }
        let tail = physical_row_cnt % 64;
        if tail != 0
          && let Some(last) = dst_null.last_mut()
        {
          *last &= (1_u64 << tail) - 1;
        }
        BatchCol::Bool {
          bit_li,
          null_li,
          len,
        }
        .recycle(scratch);
        Some(ColumnVec::from_bool_parts(
          ty,
          dst_bits,
          physical_row_cnt,
          dst_null,
        ))
      }
    },
    (other, _) => {
      other.recycle(scratch);
      None
    }
  }
}
