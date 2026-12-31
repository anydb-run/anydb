//! Combinatorial subset iteration helpers shared by object-layer quorum and heal paths.

/// Advances `idx_li` in place to the next lexicographical `k`-element subset of `0..n`.
///
/// Returns `false` when `idx_li` is already the final subset, empty, or wider than `n`.
#[must_use]
pub fn next_k_subset(idx_li: &mut [usize], n: usize) -> bool {
  let k = idx_li.len();
  if k == 0 || k > n {
    return false;
  }
  for pos in (0..k).rev() {
    if idx_li[pos] < n - k + pos {
      idx_li[pos] += 1;
      for next in (pos + 1)..k {
        idx_li[next] = idx_li[next - 1] + 1;
      }
      return true;
    }
  }
  false
}
