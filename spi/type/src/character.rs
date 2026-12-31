//! Shared character widths for SQL declarations, assignments and row codecs.

use core::iter::repeat_n;
use std::borrow::Cow;

use crate::{SqlType, TypeErr, TypeResult};

/// A validated character count for varchar(n) or char(n).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CharacterWidth(i32);

impl CharacterWidth {
  /// PostgreSQL's maximum declared character length.
  pub const MAX: i32 = 10_485_760;
  /// PostgreSQL includes the varlena header in the catalog modifier.
  const HEADER: i32 = 4;

  /// Validates a declared width before adding the catalog header.
  pub const fn new(width: i32) -> Option<Self> {
    if width > 0 && width <= Self::MAX {
      Some(Self(width))
    } else {
      None
    }
  }

  /// Builds a width clamped into `1..=MAX` for a compile-time catalog literal.
  ///
  /// A catalog definition fixes its column width as a constant and has no error
  /// channel, so this constructor never panics; every width inside the declared
  /// range comes back unchanged.
  pub const fn clamped(width: i32) -> Self {
    if width < 1 {
      Self(1)
    } else if width > Self::MAX {
      Self(Self::MAX)
    } else {
      Self(width)
    }
  }

  /// Resolves the declaration shared by table columns and expression casts.
  pub fn modifier(ty: SqlType, args: &[i32]) -> TypeResult<i32> {
    let width = match args {
      [] if ty == SqlType::Bpchar => 1,
      [] => return Ok(-1),
      [n] => *n,
      _ => return Err(TypeErr::InvalidLen(args.len())),
    };
    Self::new(width)
      .map(Self::typmod)
      .ok_or(TypeErr::InvalidValue("invalid character length"))
  }

  /// Decodes a bounded character modifier. Unbounded columns have no width.
  pub const fn from_typmod(typmod: i32) -> Option<Self> {
    if typmod <= Self::HEADER {
      return None;
    }
    Self::new(typmod - Self::HEADER)
  }

  /// Returns the catalog modifier.
  pub const fn typmod(self) -> i32 {
    self.0 + Self::HEADER
  }

  /// Returns the declared character count.
  pub const fn get(self) -> i32 {
    self.0
  }

  /// Byte boundary after the last allowed character, only if there is excess.
  #[inline]
  pub fn overflow_start(self, value: &str) -> Option<usize> {
    let width = self.0 as usize;
    if value.len() <= width {
      return None;
    }
    value.char_indices().nth(width).map(|(offset, _)| offset)
  }

  /// An explicit varchar cast borrows even a shortened UTF-8 prefix.
  #[inline]
  pub fn truncate(self, value: &str) -> &str {
    &value[..self.overflow_start(value).unwrap_or(value.len())]
  }

  /// SQL assignment may discard only excess ASCII spaces.
  #[inline]
  pub fn assign(self, value: &str) -> TypeResult<&str> {
    let fitted = self.truncate(value);
    self.validate_tail(value, fitted.len())?;
    Ok(fitted)
  }

  #[inline]
  fn validate_tail(self, value: &str, kept: usize) -> TypeResult<()> {
    if kept < value.len() && value.as_bytes()[kept..].iter().any(|&b| b != b' ') {
      return Err(TypeErr::StringTooLong(self.0));
    }
    Ok(())
  }

  /// An explicit char cast pads short input and truncates long input.
  pub fn cast_fixed(self, value: &str) -> Cow<'_, str> {
    let width = self.0 as usize;
    let mut chars = value.chars();
    let count = chars.by_ref().take(width).count();
    if count == width {
      return Cow::Borrowed(&value[..value.len() - chars.as_str().len()]);
    }
    let mut padded = String::with_capacity(value.len() + width - count);
    padded.push_str(value);
    padded.extend(repeat_n(' ', width - count));
    Cow::Owned(padded)
  }

  /// Assignment to char(n) permits truncation of ASCII spaces only.
  pub fn assign_fixed(self, value: &str) -> TypeResult<Cow<'_, str>> {
    let fitted = self.cast_fixed(value);
    self.validate_tail(value, fitted.len())?;
    Ok(fitted)
  }
}
