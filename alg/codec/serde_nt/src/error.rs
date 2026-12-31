use std::{fmt, result};

use nt_syntax::SyntaxError;
use serde::{de, ser};
use thiserror::Error as ThisError;

/// NestedText leaves are strings only; byte arrays are unsupported
pub(crate) const ERR_BYTES: &str = "NestedText does not support byte arrays";
/// Dictionary keys must be strings
pub(crate) const ERR_KEY_STR: &str = "NestedText dictionary keys must be strings";
/// Expected a list value
pub(crate) const ERR_LIST: &str = "expected a list value";
/// Expected a dictionary value
pub(crate) const ERR_DICT: &str = "expected a dictionary value";
/// An enum dictionary must have exactly one key
pub(crate) const ERR_ENUM: &str = "an enum dictionary must have exactly one key";
/// Expected a string value
pub(crate) const ERR_STR: &str = "expected a string value";
/// A unit value can only be an empty string
pub(crate) const ERR_UNIT: &str = "unit expects an empty string";
/// An enum can only be represented by a string or a single-entry dictionary
pub(crate) const ERR_ENUM_FORM: &str = "an enum expects a string or a single-entry dictionary";
/// More list elements than expected
pub(crate) const ERR_EXTRA_ELEM: &str = "more list elements than expected";
/// Missing dictionary key
pub(crate) const ERR_MISSING_KEY: &str = "missing dictionary key";

/// serde_nt error
#[derive(ThisError)]
pub enum Error {
  #[error(transparent)]
  Syntax(#[from] SyntaxError),
  #[error("{0}")]
  Msg(String),
}

impl Error {
  pub fn msg(msg: impl Into<String>) -> Self {
    Self::Msg(msg.into())
  }
}

impl fmt::Debug for Error {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(self, f)
  }
}

impl de::Error for Error {
  fn custom<T: fmt::Display>(msg: T) -> Self {
    Self::Msg(msg.to_string())
  }
}

impl ser::Error for Error {
  fn custom<T: fmt::Display>(msg: T) -> Self {
    Self::Msg(msg.to_string())
  }
}

pub type Result<T> = result::Result<T, Error>;
