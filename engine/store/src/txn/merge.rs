//! Synchronous merge of the local overlay into one snapshot scan page.
//!
//! Every page fetch is awaited before a merge runs, so this module never holds
//! a borrow of the overlay across an await and a cancelled scan keeps every
//! buffered local write. A merge cursor carries the last consumed overlay key
//! into the next page instead of keeping an iterator alive.

use core::ops::Bound;

use super::types::{MutationOverlay, SCAN_PAGE_MAX};

/// One logical key/value pair returned by a snapshot scan.
pub(super) type PairLi = Vec<(Vec<u8>, Vec<u8>)>;

/// One overlay entry as seen by a merge cursor.
type OverlayPair<'a> = (&'a [u8], Option<&'a [u8]>);

/// Borrowed overlay range bound.
type OverlayBound<'a> = (Bound<&'a [u8]>, Bound<&'a [u8]>);

/// One merged scan page bounded by the caller's limit.
pub(super) struct MergeOut {
  pair_li: PairLi,
  cap: usize,
}

impl MergeOut {
  /// Starts an empty page of at most `cap` pairs.
  pub(super) const fn new(cap: usize) -> Self {
    Self {
      pair_li: Vec::new(),
      cap,
    }
  }

  /// Appends one visible pair while the page still has room.
  fn push(&mut self, key: &[u8], value: Option<&[u8]>) -> bool {
    if self.pair_li.len() >= self.cap {
      return false;
    }
    if let Some(value) = value {
      self.pair_li.push((key.to_vec(), value.to_vec()));
    }
    true
  }

  /// Appends one owned base pair while the page still has room.
  fn push_owned(&mut self, key: Vec<u8>, value: Vec<u8>) -> bool {
    if self.pair_li.len() >= self.cap {
      return false;
    }
    self.pair_li.push((key, value));
    true
  }

  /// Whether the page already holds the caller's limit.
  pub(super) fn is_full(&self) -> bool {
    self.pair_li.len() >= self.cap
  }

  /// Finishes the page, truncating any overshoot and returning its pairs.
  pub(super) fn finish(mut self) -> PairLi {
    self.pair_li.truncate(self.cap);
    self.pair_li
  }
}

/// Merges one forward base page with the overlay entries above `cursor`.
///
/// Returns whether the page is full. `cursor` advances to the last consumed
/// overlay key, so the next page resumes the merge from exactly that point.
pub(super) fn merge_forward(
  overlay: Option<&MutationOverlay>,
  out: &mut MergeOut,
  base: PairLi,
  begin: &[u8],
  cursor: &mut Option<Vec<u8>>,
  end: &[u8],
) -> bool {
  let Some(overlay) = overlay else {
    let room = out.cap.saturating_sub(out.pair_li.len());
    if room == 0 {
      return true;
    }
    if out.pair_li.is_empty() && base.len() <= room {
      out.pair_li = base;
    } else {
      out.pair_li.extend(base.into_iter().take(room));
    }
    return out.is_full();
  };
  let cursor_key = cursor.clone();
  let mut iter = overlay_iter(overlay, begin, cursor_key.as_deref(), end);
  let mut pending = iter.next();
  let mut consumed = None;
  for (key, value) in base {
    while let Some((overlay_key, overlay_value)) = pending {
      if overlay_key >= key.as_slice() {
        break;
      }
      consumed = Some(overlay_key.to_vec());
      pending = iter.next();
      if !out.push(overlay_key, overlay_value) {
        *cursor = consumed;
        return true;
      }
    }
    match pending {
      Some((overlay_key, overlay_value)) if overlay_key == key.as_slice() => {
        consumed = Some(overlay_key.to_vec());
        pending = iter.next();
        if !out.push(overlay_key, overlay_value) {
          *cursor = consumed;
          return true;
        }
      }
      _ => {
        if !out.push_owned(key, value) {
          *cursor = consumed;
          return true;
        }
      }
    }
  }
  if let Some(last) = consumed {
    *cursor = Some(last);
  }
  out.is_full()
}

/// Merges one descending base page with the overlay entries below `cursor`.
pub(super) fn merge_reverse(
  overlay: Option<&MutationOverlay>,
  out: &mut MergeOut,
  base: PairLi,
  begin: &[u8],
  cursor: &mut Option<Vec<u8>>,
  end: &[u8],
) -> bool {
  let Some(overlay) = overlay else {
    let room = out.cap.saturating_sub(out.pair_li.len());
    if room == 0 {
      return true;
    }
    if out.pair_li.is_empty() && base.len() <= room {
      out.pair_li = base;
    } else {
      out.pair_li.extend(base.into_iter().take(room));
    }
    return out.is_full();
  };
  let cursor_key = cursor.clone();
  let mut iter = overlay_iter_rev(overlay, begin, cursor_key.as_deref(), end);
  let mut pending = iter.next();
  let mut consumed = None;
  for (key, value) in base {
    while let Some((overlay_key, overlay_value)) = pending {
      if overlay_key <= key.as_slice() {
        break;
      }
      consumed = Some(overlay_key.to_vec());
      pending = iter.next();
      if !out.push(overlay_key, overlay_value) {
        *cursor = consumed;
        return true;
      }
    }
    match pending {
      Some((overlay_key, overlay_value)) if overlay_key == key.as_slice() => {
        consumed = Some(overlay_key.to_vec());
        pending = iter.next();
        if !out.push(overlay_key, overlay_value) {
          *cursor = consumed;
          return true;
        }
      }
      _ => {
        if !out.push_owned(key, value) {
          *cursor = consumed;
          return true;
        }
      }
    }
  }
  if let Some(last) = consumed {
    *cursor = Some(last);
  }
  out.is_full()
}

/// Emits the forward overlay entries the last page left unconsumed.
pub(super) fn drain_forward(
  overlay: Option<&MutationOverlay>,
  out: &mut MergeOut,
  begin: &[u8],
  cursor: &Option<Vec<u8>>,
  end: &[u8],
) {
  if out.is_full() {
    return;
  }
  let Some(overlay) = overlay else {
    return;
  };
  for (overlay_key, overlay_value) in overlay_iter(overlay, begin, cursor.as_deref(), end) {
    if !out.push(overlay_key, overlay_value) {
      break;
    }
  }
}

/// Emits the descending overlay entries the last page left unconsumed.
pub(super) fn drain_reverse(
  overlay: Option<&MutationOverlay>,
  out: &mut MergeOut,
  begin: &[u8],
  cursor: &Option<Vec<u8>>,
  end: &[u8],
) {
  if out.is_full() {
    return;
  }
  let Some(overlay) = overlay else {
    return;
  };
  for (overlay_key, overlay_value) in overlay_iter_rev(overlay, begin, cursor.as_deref(), end) {
    if !out.push(overlay_key, overlay_value) {
      break;
    }
  }
}

/// Lazily merges overlay entries in `[begin, end)` above `cursor`.
fn overlay_iter<'a>(
  overlay: &'a MutationOverlay,
  begin: &'a [u8],
  cursor: Option<&'a [u8]>,
  end: &'a [u8],
) -> impl DoubleEndedIterator<Item = OverlayPair<'a>> + 'a {
  let start = match cursor {
    Some(key) => Bound::Excluded(key),
    None => Bound::Included(begin),
  };
  let stop = if end.is_empty() {
    Bound::Unbounded
  } else {
    Bound::Excluded(end)
  };
  let bound: OverlayBound<'a> = (start, stop);
  overlay.range::<[u8], _>(bound).filter_map(|(key, stack)| {
    stack
      .last()
      .map(|last| (key.as_slice(), last.value.as_deref()))
  })
}

/// Lazily merges the descending overlay entries in `[begin, end)` below
/// `cursor`, from the highest key down.
fn overlay_iter_rev<'a>(
  overlay: &'a MutationOverlay,
  begin: &'a [u8],
  cursor: Option<&'a [u8]>,
  end: &'a [u8],
) -> impl DoubleEndedIterator<Item = OverlayPair<'a>> + 'a {
  let start = Bound::Included(begin);
  let stop = match cursor {
    Some(key) => Bound::Excluded(key),
    None => {
      if end.is_empty() {
        Bound::Unbounded
      } else {
        Bound::Excluded(end)
      }
    }
  };
  let bound: OverlayBound<'a> = (start, stop);
  overlay
    .range::<[u8], _>(bound)
    .rev()
    .filter_map(|(key, stack)| {
      stack
        .last()
        .map(|last| (key.as_slice(), last.value.as_deref()))
    })
}

pub(super) const FLUSHED_WINDOW_MAX: usize = 1_024;
pub(super) const FLUSHED_WINDOW_BYTE: usize = 1 << 20;

pub(super) fn pick_key_li(key_li: &[Vec<u8>], pos_li: &[usize]) -> Vec<Vec<u8>> {
  pos_li.iter().map(|&pos| key_li[pos].clone()).collect()
}

pub(super) fn fill_value_li(
  out_li: &mut [Option<Vec<u8>>],
  pos_li: &[usize],
  value_li: Vec<Option<Vec<u8>>>,
) {
  for (&pos, value) in pos_li.iter().zip(value_li) {
    if let Some(slot) = out_li.get_mut(pos) {
      *slot = value;
    }
  }
}

pub(super) fn key_sub_li(key_li: &[Vec<u8>], pos_li: &[usize], idx_li: &[usize]) -> Vec<Vec<u8>> {
  idx_li
    .iter()
    .map(|&index| key_li[pos_li[index]].clone())
    .collect()
}

pub(super) fn scan_limit(limit: u32) -> (usize, u32) {
  let cap = if limit == 0 {
    u32::MAX as usize
  } else {
    limit as usize
  };
  (cap, cap.min(SCAN_PAGE_MAX as usize).max(1) as u32)
}

/// Adaptive key count of one flushed/local overlay window.
///
/// The first window probes a single key. Later windows may at most double the
/// key count and never exceed the count that the largest row seen so far fits
/// into `FLUSHED_WINDOW_BYTE`. A small leading row therefore cannot amplify the
/// next window into many large rows.
pub(super) struct WindowPlan {
  key_cap: usize,
  max_row_byte: usize,
}

impl WindowPlan {
  /// Starts with the single-key probe window.
  pub(super) const fn new() -> Self {
    Self {
      key_cap: 1,
      max_row_byte: 0,
    }
  }

  /// Current window key cap.
  pub(super) const fn key_cap(&self) -> usize {
    self.key_cap
  }

  /// Records one observed key plus value byte length.
  pub(super) fn observe(&mut self, row_byte: usize) {
    if row_byte > self.max_row_byte {
      self.max_row_byte = row_byte;
    }
  }

  /// Plans the next window after one window finished.
  pub(super) fn advance(&mut self) {
    let fit = FLUSHED_WINDOW_BYTE / self.max_row_byte.max(1);
    let probe = self.key_cap.saturating_mul(2).min(FLUSHED_WINDOW_MAX);
    self.key_cap = fit.clamp(1, FLUSHED_WINDOW_MAX).min(probe.max(1));
  }
}
