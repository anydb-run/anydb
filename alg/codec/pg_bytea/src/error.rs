use core::{error, fmt};

use byte_hex::Error as ByteHexError;

/// The input does not represent a whole sequence of bytes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
  OddLength,
  Digit,
  Escape,
}

impl fmt::Display for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      Self::OddLength => "odd hexadecimal length",
      Self::Digit => "invalid hexadecimal digit",
      Self::Escape => "invalid bytea escape",
    })
  }
}

impl error::Error for Error {}

impl From<byte_hex::Error> for Error {
  fn from(err: byte_hex::Error) -> Self {
    match err {
      ByteHexError::OddLength => Self::OddLength,
      ByteHexError::Digit => Self::Digit,
    }
  }
}
