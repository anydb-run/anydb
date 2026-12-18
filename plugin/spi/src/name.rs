//! Inline, allocation-free keys for plugin registry object names.
//!
//! Extension, function, operator, type, GUC and access-method lookups run on
//! every bind and every C-ABI call, so their keys must never allocate on the
//! read path. [`NameFold`] lower-cases a query into a stack buffer and borrows
//! already-normalized names directly, while [`ExtName`] stores an owned key in
//! a 24-byte inline buffer and only falls back to the heap for long names.

use core::{
  borrow::Borrow,
  fmt,
  hash::{Hash, Hasher},
  str,
};

/// Bytes held inline by [`ExtName`] before spilling to the heap.
pub const INLINE_CAP: usize = 24;

/// Stack buffer used when a query needs ASCII case folding.
const FOLD_CAP: usize = 64;

/// Owned normalized name key with a 24-byte inline buffer.
///
/// `Hash` delegates to the borrowed `str`, so a [`HashMap`] keyed by `ExtName`
/// accepts zero-allocation `&str` lookups through [`Borrow<str>`].
#[derive(Clone)]
pub enum ExtName {
  /// Name fits in the inline buffer.
  Inline {
    /// ASCII bytes of the normalized name.
    byte_li: [u8; INLINE_CAP],
    /// Used byte count.
    len: u8,
  },
  /// Name exceeds [`INLINE_CAP`].
  Heap(Box<str>),
}

impl ExtName {
  /// Builds the canonical extension key, applying PostgreSQL naming aliases.
  #[must_use]
  pub fn new(name: &str) -> Self {
    Self::from_str(NameFold::canonical(name).as_str())
  }

  /// Builds a plain lower-case object key without extension aliases.
  #[must_use]
  pub fn lower(name: &str) -> Self {
    Self::from_str(NameFold::plain(name).as_str())
  }

  fn from_str(name: &str) -> Self {
    let byte_li = name.as_bytes();
    if byte_li.len() <= INLINE_CAP {
      let mut buf = [0u8; INLINE_CAP];
      buf[..byte_li.len()].copy_from_slice(byte_li);
      // The length is capped at `INLINE_CAP`, so the cast cannot truncate.
      Self::Inline {
        byte_li: buf,
        len: byte_li.len() as u8,
      }
    } else {
      Self::Heap(Box::from(name))
    }
  }

  /// Borrows the normalized name.
  #[inline]
  pub fn as_str(&self) -> &str {
    match self {
      Self::Inline { byte_li, len } => {
        // SAFETY: The inline bytes are copied from a `&str` slice at `len`, so
        // they remain valid UTF-8. ASCII folding preserves multi-byte sequences.
        unsafe { str::from_utf8_unchecked(&byte_li[..usize::from(*len)]) }
      }
      Self::Heap(name) => name,
    }
  }

  /// Whether this key is stored inline without a heap allocation.
  #[inline]
  pub fn is_inline(&self) -> bool {
    matches!(self, Self::Inline { .. })
  }
}

impl Borrow<str> for ExtName {
  #[inline]
  fn borrow(&self) -> &str {
    self.as_str()
  }
}

impl Hash for ExtName {
  #[inline]
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.as_str().hash(state);
  }
}

impl PartialEq for ExtName {
  #[inline]
  fn eq(&self, other: &Self) -> bool {
    self.as_str() == other.as_str()
  }
}

impl Eq for ExtName {}

impl fmt::Debug for ExtName {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_tuple("ExtName").field(&self.as_str()).finish()
  }
}

impl fmt::Display for ExtName {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.as_str())
  }
}

impl From<&str> for ExtName {
  #[inline]
  fn from(name: &str) -> Self {
    Self::new(name)
  }
}

/// Borrowed lower-cased view of one query name.
///
/// Already-lower-case queries borrow their input untouched. Queries containing
/// ASCII upper case fold into an inline buffer, or into a heap string when
/// longer than [`FOLD_CAP`], so ordinary lookups neither allocate nor zero a
/// 64-byte stack buffer.
pub enum NameFold<'a> {
  /// Input is already lower case and stays borrowed.
  Borrowed(&'a str),
  /// Folded name fits in the inline buffer.
  Inline {
    /// ASCII bytes of the folded name.
    byte_li: [u8; FOLD_CAP],
    /// Used byte count.
    len: u8,
  },
  /// Folded name exceeds [`FOLD_CAP`].
  Heap(Box<str>),
}

impl<'a> NameFold<'a> {
  /// Folds ASCII case without applying extension aliases.
  #[must_use]
  pub fn plain(name: &'a str) -> Self {
    Self::fold(name, false)
  }

  /// Folds ASCII case and applies the known extension naming aliases.
  #[must_use]
  pub fn canonical(name: &'a str) -> Self {
    Self::fold(name, true)
  }

  fn fold(name: &'a str, canonical: bool) -> Self {
    let src = name.trim();
    let src_byte_li = src.as_bytes();
    let mut out = if src_byte_li.iter().any(u8::is_ascii_uppercase) {
      if src_byte_li.len() <= FOLD_CAP {
        // The buffer is only zero-filled when the query still needs folding, so
        // the common lower-case lookup path skips the 64-byte initialization.
        let mut byte_li = [0_u8; FOLD_CAP];
        for (dst, byte) in byte_li.iter_mut().zip(src_byte_li) {
          *dst = byte.to_ascii_lowercase();
        }
        Self::Inline {
          byte_li,
          len: src_byte_li.len() as u8,
        }
      } else {
        Self::Heap(src.to_ascii_lowercase().into_boxed_str())
      }
    } else {
      Self::Borrowed(src)
    };
    if canonical && let Some(alias) = alias_of(out.as_str()) {
      out = Self::Borrowed(alias);
    }
    out
  }

  /// Borrows the folded name.
  #[inline]
  pub fn as_str(&self) -> &str {
    match self {
      Self::Borrowed(src) => src,
      Self::Inline { byte_li, len } => {
        // SAFETY: Only ASCII bytes were lowered; non-ASCII bytes are copied
        // unchanged, so the folded prefix stays valid UTF-8.
        unsafe { str::from_utf8_unchecked(&byte_li[..usize::from(*len)]) }
      }
      Self::Heap(name) => name,
    }
  }
}

/// Canonicalizes the PostgreSQL naming variants accepted by `CREATE EXTENSION`.
fn alias_of(name: &str) -> Option<&'static str> {
  match name {
    "uuid_ossp" | "uuid-ossp" => Some("uuid-ossp"),
    "pgvector" | "vector" => Some("vector"),
    _ => None,
  }
}
