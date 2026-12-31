//! Sorted SST block-handle range coalescing shared by LSM scans and compaction.

use crate::index::BlockHandle;

/// Contiguous byte span covering sorted `BlockHandle` entries in `[start_idx, end_idx)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoalescedRange {
  /// Starting byte offset in the SST object.
  pub off: u64,
  /// Encoded byte length of the coalesced span.
  pub len: u32,
  /// First handle index covered by this range.
  pub start_idx: usize,
  /// One-past-last handle index covered by this range.
  pub end_idx: usize,
}

/// Coalesces already sorted `handles` whose inter-block gaps do not exceed
/// `max_gap_bytes` and whose merged span stays within `max_range_bytes`.
///
/// The result preserves input order and indexes back into `handles`.
pub fn coalesce_sorted_handles(
  handles: &[BlockHandle],
  max_gap_bytes: u64,
  max_range_bytes: u64,
) -> Vec<CoalescedRange> {
  let Some(first) = handles.first().copied() else {
    return Vec::new();
  };
  let mut out = Vec::new();
  let mut grp_start = first.off;
  let mut grp_end = first.off.saturating_add(u64::from(first.len));
  let mut grp_start_idx = 0_usize;
  let mut grp_end_idx = 1_usize;

  for (idx, item) in handles.iter().copied().enumerate().skip(1) {
    let Some(item_end) = item.off.checked_add(u64::from(item.len)) else {
      push_range(&mut out, grp_start, grp_end, grp_start_idx, grp_end_idx);
      grp_start = item.off;
      grp_end = item.off.saturating_add(u64::from(item.len));
      grp_start_idx = idx;
      grp_end_idx = idx + 1;
      continue;
    };
    let gap = item.off.saturating_sub(grp_end);
    let cand_end = grp_end.max(item_end);
    let cand_span = cand_end.saturating_sub(grp_start);
    if gap <= max_gap_bytes && cand_span <= max_range_bytes && u32::try_from(cand_span).is_ok() {
      grp_end = cand_end;
      grp_end_idx = idx + 1;
    } else {
      push_range(&mut out, grp_start, grp_end, grp_start_idx, grp_end_idx);
      grp_start = item.off;
      grp_end = item_end;
      grp_start_idx = idx;
      grp_end_idx = idx + 1;
    }
  }
  push_range(&mut out, grp_start, grp_end, grp_start_idx, grp_end_idx);
  out
}

fn push_range(
  out: &mut Vec<CoalescedRange>,
  start: u64,
  end: u64,
  start_idx: usize,
  end_idx: usize,
) {
  let span = end.saturating_sub(start);
  let len = u32::try_from(span).unwrap_or(u32::MAX);
  out.push(CoalescedRange {
    off: start,
    len,
    start_idx,
    end_idx,
  });
}
