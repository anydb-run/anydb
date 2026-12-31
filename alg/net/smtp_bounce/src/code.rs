//! RFC 3463 enhanced mail system status code (`X.Y.Z`) parser and representation.

use core::fmt;

/// Maximum diagnostic prefix length scanned by [`EnhancedCode::parse`] and `classify_bounce`.
pub(crate) const MAX_SCAN_BYTES: usize = 1024;

/// Truncates `text` to at most [`MAX_SCAN_BYTES`] on a valid UTF-8 character boundary.
#[inline]
#[must_use]
pub(crate) fn prefix_bound(text: &str) -> &str {
  if text.len() <= MAX_SCAN_BYTES {
    return text;
  }
  let mut end = MAX_SCAN_BYTES;
  while !text.is_char_boundary(end) {
    end -= 1;
  }
  &text[..end]
}

/// Parsed RFC 3463 enhanced status code (`class.subject.detail`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EnhancedCode {
  /// Status class: `2` (success), `4` (persistent transient), or `5` (permanent).
  pub class: u8,
  /// Status subject (`0..=999`).
  pub subject: u16,
  /// Status detail (`0..=999`).
  pub detail: u16,
}

impl EnhancedCode {
  /// Constructs a validated RFC 3463 enhanced status code.
  #[inline]
  #[must_use]
  pub const fn new(class: u8, subject: u16, detail: u16) -> Option<Self> {
    if matches!(class, 2 | 4 | 5) && subject <= 999 && detail <= 999 {
      Some(Self {
        class,
        subject,
        detail,
      })
    } else {
      None
    }
  }

  /// Parses the first RFC 3463 enhanced status code (`X.Y.Z` where `X` is `2`, `4`, or `5`)
  /// within the bounded prefix of `text`.
  #[must_use]
  pub fn parse(text: &str) -> Option<Self> {
    for token in prefix_bound(text).split(|ch: char| {
      ch.is_ascii_whitespace()
        || matches!(
          ch,
          '[' | ']' | '(' | ')' | ',' | ';' | '<' | '>' | ':' | '=' | '/' | '-' | '"' | '\''
        )
    }) {
      let trimmed = token.trim_matches(|ch: char| !ch.is_ascii_alphanumeric());
      let mut parts = trimmed.split('.');
      let (Some(a), Some(b), Some(c), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
      else {
        continue;
      };
      if a.len() != 1
        || b.is_empty()
        || b.len() > 3
        || c.is_empty()
        || c.len() > 3
        || !a.bytes().all(|byte| byte.is_ascii_digit())
        || !b.bytes().all(|byte| byte.is_ascii_digit())
        || !c.bytes().all(|byte| byte.is_ascii_digit())
      {
        continue;
      }
      let Ok(class) = a.parse::<u8>() else {
        continue;
      };
      let (Ok(subject), Ok(detail)) = (b.parse::<u16>(), c.parse::<u16>()) else {
        continue;
      };
      if let Some(code) = Self::new(class, subject, detail) {
        return Some(code);
      }
    }
    None
  }

  /// Returns the `(class, subject, detail)` tuple.
  #[inline]
  #[must_use]
  pub const fn as_tuple(self) -> (u8, u16, u16) {
    (self.class, self.subject, self.detail)
  }

  /// Returns `true` when `class == 2` (success).
  #[inline]
  #[must_use]
  pub const fn is_success(self) -> bool {
    self.class == 2
  }

  /// Returns `true` when `class == 4` (persistent transient failure).
  #[inline]
  #[must_use]
  pub const fn is_transient(self) -> bool {
    self.class == 4
  }

  /// Returns `true` when `class == 5` (permanent failure).
  #[inline]
  #[must_use]
  pub const fn is_permanent(self) -> bool {
    self.class == 5
  }
}

impl fmt::Display for EnhancedCode {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "{}.{}.{}", self.class, self.subject, self.detail)
  }
}

impl From<EnhancedCode> for (u8, u16, u16) {
  #[inline]
  fn from(code: EnhancedCode) -> Self {
    code.as_tuple()
  }
}

/// Parses an RFC 3463 enhanced status code (`X.Y.Z` where `X` is `2`, `4`, or `5`).
#[inline]
#[must_use]
pub fn parse_enhanced_code(text: &str) -> Option<(u8, u16, u16)> {
  EnhancedCode::parse(text).map(EnhancedCode::as_tuple)
}

/// Determines whether an SMTP reply (`500..=599`) or enhanced status code (`5.y.z`)
/// indicates a permanent failure.
#[inline]
#[must_use]
pub(crate) const fn is_permanent_status(
  smtp_code: Option<u16>,
  enhanced: Option<(u8, u16, u16)>,
) -> bool {
  match (smtp_code, enhanced) {
    (Some(500..=599), _) => true,
    (Some(400..=499), _) => false,
    (_, Some((5, ..))) => true,
    _ => false,
  }
}

/// Returns `true` when the SMTP reply or enhanced status code represents a `2xx` success.
#[inline]
#[must_use]
pub(crate) const fn is_success_status(
  smtp_code: Option<u16>,
  enhanced: Option<(u8, u16, u16)>,
) -> bool {
  matches!(
    (smtp_code, enhanced),
    (Some(200..=299), _) | (None, Some((2, ..)))
  )
}
