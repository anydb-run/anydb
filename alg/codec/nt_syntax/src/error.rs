use core::{fmt, result};

use thiserror::Error;

/// The same error messages as the official implementation, reused in several places (changes must stay consistent with the official docs).
/// The 6 shared across crates (`unrecognized line.` etc.) live in [`crate::consts`].
pub(crate) const ERR_INDENT: &str = "invalid indentation.";
pub(crate) const ERR_PARTIAL: &str = "invalid indentation, partial dedent.";
pub(crate) const ERR_VALUE: &str = "expected value.";
pub(crate) const ERR_EXTRA: &str = "extra content.";
pub(crate) const ERR_MULTILINE_VAL: &str = "expected a multiline value.";
pub(crate) const ERR_MULTILINE_KEY: &str = "expected a multiline key.";
pub(crate) const ERR_UNCLOSED: &str = "line ended without closing delimiter.";
pub(crate) const ERR_BARE_CR: &str =
  "value contains a bare CR (a CR is read as a line break, write it as a multiline value)";
pub(crate) const ERR_LIST_ITEM_MAP: &str =
  "list items must be strings, move nested dictionaries or lists into a submodule";
pub(crate) const ERR_ROOT_NOT_DICT: &str = "the root node must be a dictionary";
pub(crate) const ERR_KEY_NOT_PARSED: &str =
  "cannot parse the dictionary key (multiline key or missing colon)";
pub(crate) const ERR_INLINE_UNSUPPORTED: &str =
  "inline collections are not supported, use a submodule instead";
pub(crate) const ERR_DEPTH: &str = "nesting depth exceeds the implementation limit.";

/// NestedText syntax error
#[derive(Error)]
pub enum SyntaxError {
  /// Syntax error, or an internal invariant of the implementation was broken
  #[error("line {line_no}: {msg}")]
  Line { line_no: u32, msg: String },
  /// Valid NestedText, but outside the i18n subset (inline collections, nesting inside lists, multiline keys, bare CR)
  #[error("line {line_no}: {msg}")]
  Unsupported { line_no: u32, msg: String },
}

impl SyntaxError {
  /// Build a syntax error with a line number
  pub fn line(line_no: u32, msg: impl Into<String>) -> Self {
    Self::Line {
      line_no,
      msg: msg.into(),
    }
  }

  /// Build an error for something the i18n subset does not support
  pub fn unsupported(line_no: u32, msg: impl Into<String>) -> Self {
    Self::Unsupported {
      line_no,
      msg: msg.into(),
    }
  }

  /// Whether this is an active rejection by the i18n subset (the input itself is valid)
  pub fn is_unsupported(&self) -> bool {
    matches!(self, Self::Unsupported { .. })
  }

  /// Duplicate key error (same message as the official implementation)
  #[inline]
  pub fn dup_key(line_no: u32, key: impl fmt::Display) -> Self {
    Self::Line {
      line_no,
      msg: format!("duplicate key: {key}."),
    }
  }
}

impl fmt::Debug for SyntaxError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(self, f)
  }
}

pub type Result<T> = result::Result<T, SyntaxError>;
