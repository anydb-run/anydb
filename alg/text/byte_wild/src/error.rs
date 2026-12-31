use core::{error, fmt};

/// A SQL `LIKE` pattern cannot be matched.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LikeErr {
  /// The pattern ends with the escape character.
  DanglingEscape,
}

impl fmt::Display for LikeErr {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      Self::DanglingEscape => "LIKE pattern must not end with escape character",
    })
  }
}

impl error::Error for LikeErr {}
