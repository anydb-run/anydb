use std::result;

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
  Unsupported(String),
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
  /// An operation mixed incompatible operand types.
  #[error("type mismatch: {0}")]
  TypeMismatch(String),
}

pub type Result<T> = result::Result<T, Error>;
