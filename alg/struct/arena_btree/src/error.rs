use core::{error, fmt};

/// Errors returned when inserting into an [`crate::ArenaBTree`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArenaErr {
  /// Appending the key or value would exceed the `u32` byte-arena offset limit.
  OffsetOverflow,
  /// A single key or value slice exceeds the representable `u32` length (`< u32::MAX`).
  SliceTooLarge,
}

impl fmt::Display for ArenaErr {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let msg = match self {
      Self::OffsetOverflow => "arena byte offset exceeds u32 capacity",
      Self::SliceTooLarge => "slice length exceeds arena entry limit",
    };
    f.write_str(msg)
  }
}

impl error::Error for ArenaErr {}
