//! MariaDB 13 SQL front end.
//!
//! The crate implements the shared [`anydb_sql_ir::SqlParserSpi`] contract and
//! lowers MariaDB DDL, DML and utility statements onto the engine-neutral
//! [`anydb_sql_ir::IrStmt`] tree. The lexer honours backtick identifiers,
//! `ANSI_QUOTES`, optional backslash escapes, MySQL/MariaDB comments and
//! client-side `DELIMITER` directives.
//!
//! Session statements such as `SET NAMES` are validated but do not produce an
//! IR node because the shared statement set has no session-state variant.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod ddl;
mod dml;
mod error;
mod expr;
mod from;
mod lexer;
mod match_against;
mod parser;
mod query;
mod show;
mod source;
mod sql_type;
mod stmt;
mod table;
mod user;

pub use error::{ParseError, Result};
pub use parser::{ENGINE, MariaDbParser, ParseOpt, QUOTE_STYLE, parse_native};
