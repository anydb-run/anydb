//! Synchronous merge of the local overlay into one snapshot scan page.
//!
//! Every page fetch is awaited before a merge runs, so this module never holds
//! a borrow of the overlay across an await and a cancelled scan keeps every
//! buffered local write. A merge cursor carries the last consumed overlay key
//! into the next page instead of keeping an iterator alive.

use core::ops::Bound;

use super::types::MutationOverlay;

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

  /// Whether the page already holds the caller's limit.
  fn is_full(&self) -> bool {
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
    return base
      .into_iter()
      .any(|(key, value)| !out.push(&key, Some(&value)));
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
        if !out.push(&key, Some(&value)) {
          *cursor = consumed;
          return true;
        }
      }
    }
  }
  if let Some(last) = consumed {
    *cursor = Some(last);
  }
  false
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
    return base
      .into_iter()
      .any(|(key, value)| !out.push(&key, Some(&value)));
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
        if !out.push(&key, Some(&value)) {
          *cursor = consumed;
          return true;
        }
      }
    }
  }
  if let Some(last) = consumed {
    *cursor = Some(last);
  }
  false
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
