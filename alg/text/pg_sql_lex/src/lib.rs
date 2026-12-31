//! PostgreSQL 19 single-pass lexical scanner, keyword table, and comment stripper.
//!
//! The scanner never backtracks: identifiers and literals borrow the source
//! where possible, keyword recognition probes a compile-time `phf` map, and
//! [`strip_sql_comments`] applies the exact same quoting and nesting rules.

#![forbid(unsafe_code)]

pub mod comment;
pub mod error;
pub mod keyword;
mod keyword_table;
pub mod lexer;
pub mod span;
pub mod token;

pub use comment::strip_sql_comments;
pub use error::{
  Error, ErrorKind, Result, SQLSTATE_INVALID_ESCAPE_SEQUENCE, SQLSTATE_STATEMENT_TOO_COMPLEX,
  SQLSTATE_SYNTAX_ERROR,
};
pub use keyword::{KeywordCategory, KeywordInfo, lookup, lookup as keyword_lookup, word};
pub use lexer::Lexer;
pub use span::Span;
pub use token::{NumKind, StrKind, Tag, Token, TokenKind};
