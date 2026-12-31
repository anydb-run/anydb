use core::{error, fmt};

/// Errors returned by phonetic encoding functions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PhoneticErr {
  /// Input exceeds the 255-byte limit enforced by Metaphone.
  InputTooLong,
  /// Requested Metaphone output length exceeds 255 bytes.
  OutputTooLong,
  /// Requested Metaphone output length is zero.
  ZeroOutputLen,
}

impl fmt::Display for PhoneticErr {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      Self::InputTooLong => "argument exceeds the maximum length of 255 bytes",
      Self::OutputTooLong => "output exceeds the maximum length of 255 bytes",
      Self::ZeroOutputLen => "output cannot be empty string",
    })
  }
}

impl error::Error for PhoneticErr {}
