use std::{borrow::Cow, result};

use thiserror::Error;

/// Failure raised while building or parsing the shared SQL intermediate
/// representation (IR).
#[derive(Debug, Error, PartialEq, Eq)]
pub enum Error {
  /// The parser received no executable statement.
  #[error("empty SQL input")]
  EmptyInput,
  /// The statement uses a syntax no shared parser models.
  #[error("unsupported SQL feature: {0}")]
  Unsupported(Cow<'static, str>),
  /// A lexical or grammatical error at a byte offset.
  #[error("syntax error at byte {offset}: {message}")]
  Syntax {
    /// Byte offset in the source text.
    offset: usize,
    /// Human-readable detail.
    message: String,
  },
  /// An identifier violated the dialect rules.
  #[error("invalid identifier: {0}")]
  InvalidIdent(String),
  /// A literal cannot be decoded into its declared type.
  #[error("invalid literal: {0}")]
  InvalidLiteral(String),
  /// The statement nests deeper than the configured parser budget.
  #[error("statement nesting depth exceeded")]
  DepthLimitExceeded,
}

pub type Result<T> = result::Result<T, Error>;
