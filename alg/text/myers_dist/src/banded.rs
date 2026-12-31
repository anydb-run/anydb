//! Weighted Levenshtein DP and Ukkonen asymmetric banded pruning.
//!
//! Matches PostgreSQL `levenshtein` and `levenshtein_less_equal` semantics for
//! all non-negative `(ins, del, sub)` weights including zero and asymmetric costs.

#[cfg(feature = "alloc")]
use alloc::vec;
use core::mem::swap;

use crate::{Cost, error::Error, myers::STACK_MAX_LEN};

/// Stack row capacity covering stripped shorter lengths up to 256 plus column zero.
const STACK_ROW_LEN: usize = STACK_MAX_LEN + 1;

/// Sentinel stored for cells outside the active band or strictly above `max_d`.
const BAND_INF: u64 = u64::MAX;

/// Computes exact cost when one side is empty or a weight is zero allows O(1) resolution.
#[inline]
fn trivial_distance(left_len: usize, right_len: usize, cost: Cost) -> Result<Option<u64>, Error> {
  if left_len == 0 {
    return (right_len as u64)
      .checked_mul(cost.ins)
      .ok_or(Error::Overflow)
      .map(Some);
  }
  if right_len == 0 {
    return (left_len as u64)
      .checked_mul(cost.del)
      .ok_or(Error::Overflow)
      .map(Some);
  }
  if cost.ins == 0 && cost.del == 0 {
    return Ok(Some(0));
  }
  if cost.sub == 0 {
    let val = if left_len >= right_len {
      ((left_len - right_len) as u64)
        .checked_mul(cost.del)
        .ok_or(Error::Overflow)?
    } else {
      ((right_len - left_len) as u64)
        .checked_mul(cost.ins)
        .ok_or(Error::Overflow)?
    };
    return Ok(Some(val));
  }
  Ok(None)
}

/// Runs full two-row DP in `u64` when guaranteed free of overflow, else falls back to `u128`.
fn full_dp_rows<'a, T: PartialEq>(
  left: &[T],
  right: &[T],
  cost: Cost,
  mut prev: &'a mut [u64],
  mut curr: &'a mut [u64],
) -> Result<u64, Error> {
  let cols = right.len();
  // Worst-case upper bound is deleting all of `left` and inserting all of `right`.
  let max_bound = (left.len() as u128) * (cost.del as u128) + (cols as u128) * (cost.ins as u128);
  if max_bound > u64::MAX as u128 {
    return full_dp_u128(left, right, cost);
  }

  for (idx, slot) in prev.iter_mut().enumerate().take(cols + 1) {
    *slot = (idx as u64) * cost.ins;
  }

  for (row, left_item) in left.iter().enumerate() {
    curr[0] = ((row + 1) as u64) * cost.del;
    for (col, right_item) in right.iter().enumerate() {
      let sub = if left_item == right_item { 0 } else { cost.sub };
      let replace = prev[col].saturating_add(sub);
      let delete = prev[col + 1] + cost.del;
      let insert = curr[col] + cost.ins;
      curr[col + 1] = replace.min(delete).min(insert);
    }
    swap(&mut prev, &mut curr);
  }

  Ok(prev[cols])
}

/// Overflow-safe `u128` DP used only when `left.len() * del + right.len() * ins > u64::MAX`.
fn full_dp_u128<T: PartialEq>(left: &[T], right: &[T], cost: Cost) -> Result<u64, Error> {
  let cols = right.len();
  let ins = cost.ins as u128;
  let del = cost.del as u128;
  let sub_cost = cost.sub as u128;

  #[cfg(feature = "alloc")]
  {
    let mut prev = vec![0u128; cols + 1];
    let mut curr = vec![0u128; cols + 1];
    for (idx, slot) in prev.iter_mut().enumerate() {
      *slot = (idx as u128) * ins;
    }
    for (row, left_item) in left.iter().enumerate() {
      curr[0] = ((row + 1) as u128) * del;
      for (col, right_item) in right.iter().enumerate() {
        let sub = if left_item == right_item { 0 } else { sub_cost };
        let replace = prev[col].saturating_add(sub);
        let delete = prev[col + 1].saturating_add(del);
        let insert = curr[col].saturating_add(ins);
        curr[col + 1] = replace.min(delete).min(insert);
      }
      swap(&mut prev, &mut curr);
    }
    u64::try_from(prev[cols]).map_err(|_| Error::Overflow)
  }

  #[cfg(not(feature = "alloc"))]
  {
    if cols >= STACK_ROW_LEN {
      return Err(Error::InputTooLong);
    }
    let mut prev = [0u128; STACK_ROW_LEN];
    let mut curr = [0u128; STACK_ROW_LEN];
    for (idx, slot) in prev.iter_mut().enumerate().take(cols + 1) {
      *slot = (idx as u128) * ins;
    }
    for (row, left_item) in left.iter().enumerate() {
      curr[0] = ((row + 1) as u128) * del;
      for (col, right_item) in right.iter().enumerate() {
        let sub = if left_item == right_item { 0 } else { sub_cost };
        let replace = prev[col].saturating_add(sub);
        let delete = prev[col + 1].saturating_add(del);
        let insert = curr[col].saturating_add(ins);
        curr[col + 1] = replace.min(delete).min(insert);
      }
      swap(&mut prev, &mut curr);
    }
    u64::try_from(prev[cols]).map_err(|_| Error::Overflow)
  }
}

/// Computes exact unbounded weighted Levenshtein distance for stripped slices.
pub(crate) fn try_full_dp<T: PartialEq>(left: &[T], right: &[T], cost: Cost) -> Result<u64, Error> {
  if let Some(d) = trivial_distance(left.len(), right.len(), cost)? {
    return Ok(d);
  }
  let (left, right, cost) = if left.len() >= right.len() {
    (left, right, cost)
  } else {
    (
      right,
      left,
      Cost {
        ins: cost.del,
        del: cost.ins,
        sub: cost.sub,
      },
    )
  };
  let cols = right.len();
  if cols < STACK_ROW_LEN {
    let mut prev = [0u64; STACK_ROW_LEN];
    let mut curr = [0u64; STACK_ROW_LEN];
    return full_dp_rows(left, right, cost, &mut prev[..=cols], &mut curr[..=cols]);
  }
  #[cfg(feature = "alloc")]
  {
    let mut prev = vec![0u64; cols + 1];
    let mut curr = vec![0u64; cols + 1];
    full_dp_rows(left, right, cost, &mut prev, &mut curr)
  }
  #[cfg(not(feature = "alloc"))]
  {
    Err(Error::InputTooLong)
  }
}

/// Runs Ukkonen asymmetric banded DP with strict `max_d < u64::MAX`.
///
/// Moving below the diagonal (`i > j`) requires at least `i - j` deletions, and
/// moving above the diagonal (`j > i`) requires at least `j - i` insertions.
/// Substitution never changes the diagonal offset, so `cost.sub` does not widen
/// the band, and zero `ins` or `del` correctly leaves that side unbounded.
fn banded_dp_rows<'a, T: PartialEq>(
  left: &[T],
  right: &[T],
  cost: Cost,
  max_d: u64,
  mut prev: &'a mut [u64],
  mut curr: &'a mut [u64],
) -> u64 {
  let rows = left.len();
  let cols = right.len();
  let cap = max_d + 1;

  let max_below = max_d
    .checked_div(cost.del)
    .and_then(|v| usize::try_from(v).ok())
    .unwrap_or(rows)
    .min(rows);
  let max_above = max_d
    .checked_div(cost.ins)
    .and_then(|v| usize::try_from(v).ok())
    .unwrap_or(cols)
    .min(cols);

  if rows > cols && rows - cols > max_below {
    return cap;
  }
  if cols > rows && cols - rows > max_above {
    return cap;
  }

  let first_max = max_above.min(cols);
  prev[0] = 0;
  for (idx, slot) in prev.iter_mut().enumerate().take(first_max + 1).skip(1) {
    let val = (idx as u64).saturating_mul(cost.ins);
    *slot = if val > max_d { BAND_INF } else { val };
  }
  if first_max < cols {
    prev[first_max + 1] = BAND_INF;
  }

  for (row, left_item) in left.iter().enumerate() {
    let row_no = row + 1;
    let low = row_no.saturating_sub(max_below).max(1);
    let high = row_no.saturating_add(max_above).min(cols);

    let edge = if row_no <= max_below {
      let val = (row_no as u64).saturating_mul(cost.del);
      if val > max_d { BAND_INF } else { val }
    } else {
      BAND_INF
    };
    curr[0] = edge;
    let mut row_min = edge;

    if low > 1 {
      curr[low - 1] = BAND_INF;
    }
    if high < cols {
      curr[high + 1] = BAND_INF;
    }

    for col in low..=high {
      let sub = if left_item == &right[col - 1] {
        0
      } else {
        cost.sub
      };
      let replace = prev[col - 1].saturating_add(sub);
      let delete = prev[col].saturating_add(cost.del);
      let insert = curr[col - 1].saturating_add(cost.ins);
      let val = replace.min(delete).min(insert);
      let cell = if val > max_d { BAND_INF } else { val };
      curr[col] = cell;
      if cell < row_min {
        row_min = cell;
      }
    }

    if row_min == BAND_INF {
      return cap;
    }
    swap(&mut prev, &mut curr);
  }

  let ans = prev[cols];
  if ans > max_d { cap } else { ans }
}

/// Computes `min(distance, max_d + 1)` for stripped slices and non-negative weights.
pub(crate) fn try_banded_dp<T: PartialEq>(
  left: &[T],
  right: &[T],
  cost: Cost,
  max_d: u64,
) -> Result<u64, Error> {
  if max_d == u64::MAX {
    return try_full_dp(left, right, cost);
  }
  let cap = max_d + 1;

  match trivial_distance(left.len(), right.len(), cost) {
    Ok(Some(d)) => return Ok(d.min(cap)),
    Err(Error::Overflow) => return Ok(cap),
    Err(e) => return Err(e),
    Ok(None) => {}
  }

  let (left, right, cost) = if left.len() >= right.len() {
    (left, right, cost)
  } else {
    (
      right,
      left,
      Cost {
        ins: cost.del,
        del: cost.ins,
        sub: cost.sub,
      },
    )
  };
  let cols = right.len();
  if cols < STACK_ROW_LEN {
    let mut prev = [BAND_INF; STACK_ROW_LEN];
    let mut curr = [BAND_INF; STACK_ROW_LEN];
    return Ok(banded_dp_rows(
      left,
      right,
      cost,
      max_d,
      &mut prev[..=cols],
      &mut curr[..=cols],
    ));
  }
  #[cfg(feature = "alloc")]
  {
    let mut prev = vec![BAND_INF; cols + 1];
    let mut curr = vec![BAND_INF; cols + 1];
    Ok(banded_dp_rows(
      left, right, cost, max_d, &mut prev, &mut curr,
    ))
  }
  #[cfg(not(feature = "alloc"))]
  {
    Err(Error::InputTooLong)
  }
}

/// Scalar two-row full DP reference for byte slices (unit cost `(1, 1, 1)`).
#[cfg(feature = "alloc")]
#[doc(hidden)]
pub fn dp_bytes_scalar(left: &[u8], right: &[u8]) -> usize {
  let (left, right) = if left.len() >= right.len() {
    (left, right)
  } else {
    (right, left)
  };
  let cols = right.len();
  if cols == 0 {
    return left.len();
  }

  let mut prev_stack = [0usize; STACK_ROW_LEN];
  let mut curr_stack = [0usize; STACK_ROW_LEN];
  if cols < STACK_ROW_LEN {
    return dp_bytes_scalar_rows(
      left,
      right,
      &mut prev_stack[..=cols],
      &mut curr_stack[..=cols],
    );
  }
  let mut prev = vec![0usize; cols + 1];
  let mut curr = vec![0usize; cols + 1];
  dp_bytes_scalar_rows(left, right, &mut prev, &mut curr)
}

#[cfg(feature = "alloc")]
fn dp_bytes_scalar_rows<'a>(
  left: &[u8],
  right: &[u8],
  mut prev: &'a mut [usize],
  mut curr: &'a mut [usize],
) -> usize {
  for (idx, slot) in prev.iter_mut().enumerate() {
    *slot = idx;
  }
  for (row, &left_b) in left.iter().enumerate() {
    curr[0] = row + 1;
    for (col, &right_b) in right.iter().enumerate() {
      let sub = usize::from(left_b != right_b);
      let replace = prev[col] + sub;
      let delete = prev[col + 1] + 1;
      let insert = curr[col] + 1;
      curr[col + 1] = replace.min(delete).min(insert);
    }
    swap(&mut prev, &mut curr);
  }
  prev[right.len()]
}
