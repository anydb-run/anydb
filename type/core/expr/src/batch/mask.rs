//! Three-valued bit masks shared by the SIMD predicate kernels.

use super::{WORD_BIT, word_len};

/// Three-valued result of one vectorized predicate.
///
/// `true_mask` selects rows where the predicate is `TRUE`; `non_null` selects
/// rows where it is `TRUE` or `FALSE`, so a bit absent from both is SQL
/// `UNKNOWN`. Keeping the validity plane separate is what lets a negation invert
/// only known truth values instead of turning `NULL` into `TRUE`.
pub(super) struct BoolMask {
  /// Rows where the predicate is `TRUE`.
  pub(super) true_mask: Vec<u64>,
  /// Rows where the predicate is not `NULL`.
  pub(super) non_null: Vec<u64>,
}

impl BoolMask {
  /// Empty mask for `row_len` rows.
  pub(super) fn new(row_len: usize) -> Self {
    let word_len = word_len(row_len);
    Self {
      true_mask: vec![0_u64; word_len],
      non_null: vec![0_u64; word_len],
    }
  }
}

/// Low `lane_len` bits set.
pub(super) const fn low_mask(lane_len: usize) -> u64 {
  if lane_len >= WORD_BIT {
    u64::MAX
  } else {
    (1_u64 << lane_len) - 1
  }
}

/// Writes block bits into the word mask.
pub(super) fn write_mask(mask: &mut [u64], row: usize, bit: u64, lane_len: usize) {
  let word = row / WORD_BIT;
  let shift = row % WORD_BIT;
  mask[word] |= bit << shift;
  if shift + lane_len > WORD_BIT {
    mask[word + 1] |= bit >> (WORD_BIT - shift);
  }
}
