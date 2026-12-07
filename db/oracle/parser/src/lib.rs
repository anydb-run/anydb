//! Oracle SQL front end.
//!
//! The crate implements the shared [`anydb_sql_ir::SqlParserSpi`] contract and
//! lowers Oracle statements onto the engine-neutral
//! [`anydb_sql_ir::IrStmt`] tree. Grammar and the full lexer land with the
//! parser wave; this scaffold fixes the dialect binding and the error model so
//! the server crate can already select the front end.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![forbid(unsafe_code)]

mod error;
mod parser;

pub use error::{ParseError, Result};
pub use parser::{ENGINE, OracleParser, ParseOpt, QUOTE_STYLE, parse_native};
