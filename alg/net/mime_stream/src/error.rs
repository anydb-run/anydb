use std::result;

use thiserror::Error;

#[derive(Error, Debug, Clone, PartialEq, Eq)]
pub enum Error {
  #[error("header total size exceeds limit of {limit} byte")]
  HeaderTooLarge { limit: usize },

  #[error("header line length exceeds limit of {limit} byte")]
  HeaderLineTooLong { limit: usize },

  #[error("form text fields total size exceeds limit of {limit} byte")]
  FormTextTooLarge { limit: usize },

  #[error("multipart part count exceeds limit of {limit}")]
  TooManyParts { limit: usize },

  #[error("multipart nesting depth exceeds limit of {limit}")]
  MaxNestDepth { limit: usize },

  #[error("crlf injection detected in header")]
  CrlfInjection,

  #[error("malformed header: {0}")]
  MalformedHeader(&'static str),

  #[error("malformed mime: {0}")]
  MalformedMime(&'static str),

  #[error("invalid dot-stuffed stream")]
  InvalidDotStream,
}

pub type Result<T> = result::Result<T, Error>;
