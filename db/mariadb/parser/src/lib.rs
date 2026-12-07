//! MariaDB 13 SQL front end.
//!
//! The crate implements the shared [`anydb_sql_ir::SqlParserSpi`] contract and
//! hands every statement to the engine-neutral [`anydb_sql_ir::IrStmt`] tree.
//! Lexer and grammar coverage lands with the MariaDB parser wave; this scaffold
//! owns the static registration and the native diagnostic mapping.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod error;
mod parser;

pub use error::{ParseError, Result};
pub use parser::{ENGINE, MariaDbParser, ParseOpt, QUOTE_STYLE, parse_native};
