use std::result;

use thiserror::Error;

#[derive(Error, Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
  #[error("unexpected end of input")]
  Eof,
  #[error("trailing bytes after value")]
  Trailing,
  #[error("invalid packing header")]
  Packing,
  #[error("invalid utf-8")]
  Utf8,
  #[error("invalid enum variant")]
  Variant,
  #[error("invalid bit pattern")]
  BitPattern,
  #[error("length overflow")]
  Len,
  #[error("invalid struct metadata")]
  Meta,
  #[error("duplicate map key or set element")]
  DuplicateKey,
}

pub type Result<T> = result::Result<T, Error>;
