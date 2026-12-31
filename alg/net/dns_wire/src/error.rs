use core::result;

use thiserror::Error;

/// Errors returned when encoding or decoding DNS wire data.
#[derive(Error, Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
  #[error("buffer too small")]
  BufferTooSmall,
  #[error("unexpected end of input")]
  Truncated,
  #[error("trailing bytes after message")]
  TrailingBytes,
  #[error("empty domain label")]
  EmptyLabel,
  #[error("domain label exceeds 63 bytes")]
  LabelTooLong,
  #[error("domain name exceeds 255 bytes")]
  NameTooLong,
  #[error("invalid domain name encoding")]
  InvalidName,
  #[error("invalid compression pointer")]
  InvalidPtr,
  #[error("compression pointer jump limit exceeded")]
  PtrJumpLimit,
  #[error("invalid record data")]
  InvalidRData,
  #[error("record data exceeds 65535 bytes")]
  RDataTooLong,
  #[error("invalid character string")]
  InvalidCharString,
  #[error("invalid TXT record")]
  InvalidTxt,
  #[error("invalid OPT record")]
  InvalidOpt,
  #[error("invalid CAA tag")]
  InvalidCaaTag,
  #[error("section count exceeds 65535")]
  CountOverflow,
  #[error("invalid TCP frame length")]
  InvalidFrameLen,
}

/// Result alias using this crate's [`enum@Error`].
pub type Result<T> = result::Result<T, Error>;
