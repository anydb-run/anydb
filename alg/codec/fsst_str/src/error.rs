use core::{error, fmt};

/// Error returned when decoding a serialized symbol table or compressed string.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
  /// Header magic, version, or trailing byte layout does not match the format.
  InvalidFormat,
  /// Input ended before the expected table payload or escaped literal byte.
  Truncated,
  /// Compressed stream referenced a symbol code outside the loaded table.
  InvalidSymbolCode,
  /// Serialized table declared a symbol length outside `1..=8`.
  InvalidTable,
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let msg = match self {
      Self::InvalidFormat => "invalid FSST format",
      Self::Truncated => "truncated FSST input",
      Self::InvalidSymbolCode => "invalid FSST symbol code",
      Self::InvalidTable => "invalid FSST symbol table",
    };
    f.write_str(msg)
  }
}

impl error::Error for Error {}
