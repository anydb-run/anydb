//! Half-open key ranges over the ordered byte keyspace.

use core::{cmp::Ordering, hash::Hasher};

use ihash::IHasher;

use crate::error::Error;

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

  /// Whether this endpoint is unbounded.
  #[inline]
  pub(crate) const fn is_unbounded(&self) -> bool {
    matches!(self, Self::Unbounded)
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

  /// Half-open range rejected when `begin` is not below `end`.
  #[inline]
  pub fn checked(begin: impl AsRef<[u8]>, end: impl AsRef<[u8]>) -> Result<Self, Error> {
    let begin = begin.as_ref();
    let end = end.as_ref();
    if begin >= end {
      return Err(Error::KeyRange("begin must be below end"));
    }
    Ok(Self::new(begin, end))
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

  /// Whether this range spans the whole keyspace.
  #[inline]
  pub const fn is_all(&self) -> bool {
    self.begin.is_unbounded() && self.end.is_unbounded()
  }

  /// Stable 64-bit digest of both endpoints.
  ///
  /// Long transactions fold this digest into their read-set fingerprint.
  pub fn fingerprint(&self) -> u64 {
    let mut hasher = IHasher::new();
    write_bound(&mut hasher, &self.begin);
    write_bound(&mut hasher, &self.end);
    hasher.finish()
  }
}

/// Feeds one endpoint into a read-set hasher.
fn write_bound(hasher: &mut IHasher, bound: &KeyBound) {
  match bound {
    KeyBound::Unbounded => hasher.write_u8(0),
    KeyBound::Included(key) => {
      hasher.write_u8(1);
      hasher.write_usize(key.len());
      hasher.write(key);
    }
    KeyBound::Excluded(key) => {
      hasher.write_u8(2);
      hasher.write_usize(key.len());
      hasher.write(key);
    }
  }
}

impl Default for KeyRange {
  #[inline]
  fn default() -> Self {
    Self::all()
  }
}

/// Smallest key strictly above every key starting with `prefix`.
///
/// Returns `None` when the prefix is empty or consists only of `0xFF` bytes,
/// because no finite successor exists at the end of the keyspace.
pub fn strinc(prefix: &[u8]) -> Option<Vec<u8>> {
  let pos = prefix.iter().rposition(|&byte| byte != u8::MAX)?;
  let mut next = prefix[..=pos].to_vec();
  next[pos] += 1;
  Some(next)
}
