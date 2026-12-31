use core::{error::Error as CoreError, fmt};

/// Error returned by Vacuum Filter operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
  /// Filter could not place the item after reaching the eviction limit; all prior items remain intact.
  Full,
  /// Requested capacity overflows addressable memory bounds.
  CapacityOverflow,
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Full => f.write_str("vacuum filter is full"),
      Self::CapacityOverflow => f.write_str("vacuum filter capacity overflow"),
    }
  }
}

impl CoreError for Error {}
