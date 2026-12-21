//! Half-open key ranges over the ordered byte keyspace.

use core::cmp::Ordering;

/// Inclusive start and exclusive end keys of one KV scan.
pub type KvScanBounds = (Vec<u8>, Vec<u8>);

/// One endpoint of a [`KeyRange`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum KeyBound {
  /// No bound on this side.
  Unbounded,
  /// The endpoint key belongs to the range.
  Included(Vec<u8>),
  /// The endpoint key is outside the range.
  Excluded(Vec<u8>),
}

impl KeyBound {
  /// Bound key, or `None` for an infinite endpoint.
  #[inline]
  pub fn as_key(&self) -> Option<&[u8]> {
    match self {
      Self::Unbounded => None,
      Self::Included(key) | Self::Excluded(key) => Some(key),
    }
  }

  /// Whether `key` is not below this lower bound.
  fn admits_lower(&self, key: &[u8]) -> bool {
    match self {
      Self::Unbounded => true,
      Self::Included(bound) => key >= bound.as_slice(),
      Self::Excluded(bound) => key > bound.as_slice(),
    }
  }

  /// Whether `key` is below this upper bound.
  fn admits_upper(&self, key: &[u8]) -> bool {
    match self {
      Self::Unbounded => true,
      Self::Included(bound) => key <= bound.as_slice(),
      Self::Excluded(bound) => key < bound.as_slice(),
    }
  }
}

/// A `[begin, end)` interval over byte keys.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct KeyRange {
  /// Lower endpoint.
  pub begin: KeyBound,
  /// Upper endpoint.
  pub end: KeyBound,
}

impl KeyRange {
  /// The whole keyspace.
  #[inline]
  pub const fn all() -> Self {
    Self {
      begin: KeyBound::Unbounded,
      end: KeyBound::Unbounded,
    }
  }

  /// Half-open `[begin, end)` range.
  #[inline]
  pub fn new(begin: impl AsRef<[u8]>, end: impl AsRef<[u8]>) -> Self {
    Self {
      begin: KeyBound::Included(begin.as_ref().to_vec()),
      end: KeyBound::Excluded(end.as_ref().to_vec()),
    }
  }

  /// Range from explicit endpoints.
  #[inline]
  pub const fn with_bound(begin: KeyBound, end: KeyBound) -> Self {
    Self { begin, end }
  }

  /// Every key starting with `prefix`.
  ///
  /// An empty or all-`0xFF` prefix has no finite successor, so the end stays
  /// unbounded and the range reaches the keyspace edge.
  pub fn prefix_range(prefix: &[u8]) -> Self {
    let begin = KeyBound::Included(prefix.to_vec());
    let end = match strinc(prefix) {
      Some(end) => KeyBound::Excluded(end),
      None => KeyBound::Unbounded,
    };
    Self { begin, end }
  }

  /// Whether `key` lies inside the range.
  #[inline]
  pub fn contains(&self, key: &[u8]) -> bool {
    self.begin.admits_lower(key) && self.end.admits_upper(key)
  }

  /// Converts the bounds into the inclusive start and exclusive end that a
  /// half-open KV scan accepts.
  ///
  /// An excluded lower bound and an included upper bound advance to their
  /// immediate successor ([`next_key`]); an unbounded side becomes an empty
  /// vector, the wire convention for "open at the keyspace edge".
  ///
  /// Callers that accept arbitrary ranges must prefer [`Self::try_to_kv_bounds`],
  /// because an empty range would otherwise collapse into an unbounded scan.
  pub fn to_kv_bounds(&self) -> KvScanBounds {
    let begin = match &self.begin {
      KeyBound::Included(key) => key.clone(),
      KeyBound::Excluded(key) => next_key(key),
      KeyBound::Unbounded => Vec::new(),
    };
    let end = match &self.end {
      KeyBound::Included(key) => next_key(key),
      KeyBound::Excluded(key) => key.clone(),
      KeyBound::Unbounded => Vec::new(),
    };
    (begin, end)
  }

  /// Safe conversion to the inclusive start and exclusive end of a KV scan.
  ///
  /// Returns `None` when the range contains no key, so callers short-circuit
  /// instead of turning an empty bound into a full-keyspace scan.
  pub fn try_to_kv_bounds(&self) -> Option<KvScanBounds> {
    if self.is_empty() {
      return None;
    }
    Some(self.to_kv_bounds())
  }

  /// Whether the range contains no key at all.
  pub fn is_empty(&self) -> bool {
    // The empty key is the minimum, so an excluded empty end leaves nothing.
    if matches!(&self.end, KeyBound::Excluded(end) if end.is_empty()) {
      return true;
    }
    let (Some(begin), Some(end)) = (self.begin.as_key(), self.end.as_key()) else {
      return false;
    };
    match begin.cmp(end) {
      Ordering::Greater => true,
      // `k` has no other key between itself and `k || [0x00]`, so two excluded
      // neighbours enclose an empty interval.
      Ordering::Less => {
        matches!(
          (&self.begin, &self.end),
          (KeyBound::Excluded(_), KeyBound::Excluded(_))
        ) && end.len() == begin.len() + 1
          && end[begin.len()] == 0
          && end[..begin.len()] == *begin
      }
      Ordering::Equal => !matches!(
        (&self.begin, &self.end),
        (KeyBound::Included(_), KeyBound::Included(_))
      ),
    }
  }

  /// Merges overlapping or adjacent ranges into ascending disjoint ranges.
  ///
  /// Empty ranges are dropped. Ranges that only touch at a key are merged
  /// unless both sides exclude that key, in which case the key itself would
  /// be lost.
  pub fn merge_li(range_li: Vec<Self>) -> Vec<Self> {
    fn begin_cmp(left: &KeyBound, right: &KeyBound) -> Ordering {
      match (left, right) {
        (KeyBound::Unbounded, KeyBound::Unbounded) => Ordering::Equal,
        (KeyBound::Unbounded, _) => Ordering::Less,
        (_, KeyBound::Unbounded) => Ordering::Greater,
        (KeyBound::Included(left), KeyBound::Included(right))
        | (KeyBound::Excluded(left), KeyBound::Excluded(right)) => left.cmp(right),
        (KeyBound::Included(_), KeyBound::Excluded(_)) => Ordering::Less,
        (KeyBound::Excluded(_), KeyBound::Included(_)) => Ordering::Greater,
      }
    }

    fn end_cmp(left: &KeyBound, right: &KeyBound) -> Ordering {
      match (left, right) {
        (KeyBound::Unbounded, KeyBound::Unbounded) => Ordering::Equal,
        (KeyBound::Unbounded, _) => Ordering::Greater,
        (_, KeyBound::Unbounded) => Ordering::Less,
        (KeyBound::Included(left), KeyBound::Included(right))
        | (KeyBound::Excluded(left), KeyBound::Excluded(right)) => left.cmp(right),
        (KeyBound::Included(_), KeyBound::Excluded(_)) => Ordering::Greater,
        (KeyBound::Excluded(_), KeyBound::Included(_)) => Ordering::Less,
      }
    }

    fn touches(prev_end: &KeyBound, next_begin: &KeyBound) -> bool {
      match (prev_end, next_begin) {
        (KeyBound::Unbounded, _) | (_, KeyBound::Unbounded) => true,
        (
          KeyBound::Included(prev_key) | KeyBound::Excluded(prev_key),
          KeyBound::Included(next_key) | KeyBound::Excluded(next_key),
        ) => match prev_key.cmp(next_key) {
          Ordering::Less => true,
          Ordering::Greater => false,
          Ordering::Equal => !matches!(
            (prev_end, next_begin),
            (KeyBound::Excluded(_), KeyBound::Excluded(_))
          ),
        },
      }
    }

    let mut range_li: Vec<Self> = range_li
      .into_iter()
      .filter(|range| !range.is_empty())
      .collect();
    range_li.sort_by(|left, right| {
      begin_cmp(&left.begin, &right.begin).then_with(|| end_cmp(&left.end, &right.end))
    });
    let mut merged: Vec<Self> = Vec::with_capacity(range_li.len());
    for range in range_li {
      if let Some(prev) = merged.last_mut()
        && touches(&prev.end, &range.begin)
      {
        if end_cmp(&range.end, &prev.end) == Ordering::Greater {
          prev.end = range.end;
        }
        continue;
      }
      merged.push(range);
    }
    merged
  }

  /// Advances a paginated scan cursor past `last_key` inside this range.
  ///
  /// Returns `None` when the successor leaves the range or cannot make
  /// progress. Callers must advance every non-empty page regardless of page
  /// length, because a TiKV scan may return a short non-empty page across a
  /// region boundary; only an empty page or `None` terminates the scan.
  pub fn next_page_cursor(&self, cursor: &[u8], last_key: &[u8]) -> Option<Vec<u8>> {
    let next = next_key(last_key);
    if next.as_slice() <= cursor || !self.contains(&next) {
      return None;
    }
    Some(next)
  }
}

impl Default for KeyRange {
  #[inline]
  fn default() -> Self {
    Self::all()
  }
}

/// Position of the last non-`0xFF` byte that a strict prefix successor bumps.
#[inline]
fn strinc_pos(prefix: &[u8]) -> Option<usize> {
  prefix.iter().rposition(|&byte| byte != u8::MAX)
}

/// Smallest key strictly above every key starting with `prefix`.
///
/// Returns `None` when the prefix is empty or consists only of `0xFF` bytes,
/// because no finite successor exists at the end of the keyspace.
pub fn strinc(prefix: &[u8]) -> Option<Vec<u8>> {
  let pos = strinc_pos(prefix)?;
  let mut next = Vec::with_capacity(pos + 1);
  next.extend_from_slice(&prefix[..=pos]);
  next[pos] += 1;
  Some(next)
}

/// Replaces `prefix` with its strict successor in place.
///
/// Returns `false` and leaves `prefix` unchanged when no finite successor
/// exists (empty or all-`0xFF`), matching [`strinc`]. The operation allocates
/// nothing and only shrinks the length.
pub fn strinc_in_place(prefix: &mut Vec<u8>) -> bool {
  let Some(pos) = strinc_pos(prefix) else {
    return false;
  };
  prefix[pos] += 1;
  prefix.truncate(pos + 1);
  true
}

/// Exclusive upper bound of one prefix, or an empty key at the keyspace edge.
///
/// Callers that only need a slice bound use this form: an empty vector means
/// "unbounded", matching the TiKV and Valkey convention that an empty `end_key`
/// at the edge is not representable. It never panics or truncates a prefix that
/// ends in `0xFF`.
pub fn prefix_end_or_empty(prefix: &[u8]) -> Vec<u8> {
  strinc(prefix).unwrap_or_default()
}

/// Immediate successor of one key: the key followed by a zero byte.
///
/// Unlike [`strinc`], this always produces a key strictly greater than `key`,
/// including when `key` ends in `0xFF`, so a paginated scan can always resume.
pub fn next_key(key: &[u8]) -> Vec<u8> {
  let mut next = Vec::with_capacity(key.len() + 1);
  next.extend_from_slice(key);
  next.push(0);
  next
}

/// Half-open key interval covering every key that starts with one prefix.
///
/// The end is `None` when the prefix has no finite successor, so a range never
/// silently narrows at the keyspace edge. This is the safe replacement for
/// hand-rolled `prefix_end` copies that returned an empty vector and then
/// mistook it for the smallest key.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PrefixRange {
  begin: Vec<u8>,
  end: Option<Vec<u8>>,
}

impl PrefixRange {
  /// Builds the range of every key starting with `prefix`.
  #[inline]
  pub fn new(prefix: &[u8]) -> Self {
    Self {
      begin: prefix.to_vec(),
      end: strinc(prefix),
    }
  }

  /// Inclusive lower bound.
  #[inline]
  pub fn begin(&self) -> &[u8] {
    &self.begin
  }

  /// Exclusive upper bound, or `None` at the keyspace edge.
  #[inline]
  pub fn end(&self) -> Option<&[u8]> {
    self.end.as_deref()
  }

  /// Whether `key` starts with the range prefix.
  #[inline]
  pub fn contains(&self, key: &[u8]) -> bool {
    key.starts_with(&self.begin)
  }

  /// Splits into an owned `(begin, end)` pair.
  #[inline]
  pub fn into_bound(self) -> (Vec<u8>, Option<Vec<u8>>) {
    (self.begin, self.end)
  }

  /// Converts to the general [`KeyRange`] representation.
  #[inline]
  pub fn to_key_range(&self) -> KeyRange {
    let end = match &self.end {
      Some(end) => KeyBound::Excluded(end.clone()),
      None => KeyBound::Unbounded,
    };
    KeyRange::with_bound(KeyBound::Included(self.begin.clone()), end)
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn merge_li_joins_overlapping_and_adjacent_ranges() {
    let range_li = vec![
      KeyRange::new(b"m", b"p"),
      KeyRange::new(b"a", b"b"),
      KeyRange::new(b"b", b"d"),
      KeyRange::new(b"c", b"e"),
      KeyRange::new(b"x", b"x"),
    ];
    assert_eq!(
      KeyRange::merge_li(range_li),
      vec![KeyRange::new(b"a", b"e"), KeyRange::new(b"m", b"p")]
    );
  }

  #[test]
  fn next_page_cursor_continues_after_short_page() {
    let range = KeyRange::prefix_range(b"p");
    let cursor = b"pa".to_vec();
    assert_eq!(
      range.next_page_cursor(&cursor, b"pa"),
      Some(b"pa\0".to_vec()),
      "a short non-empty page must still advance the cursor"
    );
    assert_eq!(
      range.next_page_cursor(&cursor, b"pz"),
      None,
      "the successor outside the prefix range ends the scan"
    );
  }
}
