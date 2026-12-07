//! Oracle SQL front end.
//!
//! The crate implements the shared [`anydb_sql_ir::SqlParserSpi`] contract with
//! a pure-Rust lexer and recursive-descent / Pratt parser, lowering Oracle
//! statements onto the engine-neutral [`anydb_sql_ir::IrStmt`] tree without
//! changing the IR.
//!
//! Oracle forms that the shared IR does not model directly are preserved on
//! existing nodes:
//!
//! - `FROM DUAL` normalizes to an empty `FROM` list, the documented
//!   single-row source of [`anydb_sql_ir::SelectCore`].
//! - Legacy `(+)` predicates fold into `LEFT` / `RIGHT` joins; a two-sided
//!   marker is rejected.
//! - Hierarchical clauses become `start_with` / `connect_by` calls conjoined
//!   into the filter, while `LEVEL`, `ROWNUM`, `ROWID` and
//!   `CONNECT_BY_ISLEAF` stay ordinary column references. `ORDER SIBLINGS BY`
//!   lowers to the shared `ORDER BY` list; the IR has no sibling-local sort
//!   marker.
//! - `INSERT ALL` / `INSERT FIRST` and `MERGE` map onto the existing insert and
//!   merge nodes. A `WHEN MATCHED` update followed by `DELETE WHERE` stays one
//!   update arm carrying the post-update predicate. `INSERT FIRST` and `ELSE`
//!   guards use `IS DISTINCT FROM TRUE`, so a `NULL` condition behaves like
//!   `FALSE` instead of propagating through `NOT`.
//! - `CREATE SYNONYM` lowers to a pass-through view, with a `PUBLIC` name
//!   qualifier for public synonyms, and `COMMENT ON` is validated without
//!   emitting a statement, because the shared statement set has no synonym or
//!   comment variant.
//!
//! Recursion is bounded by [`MAX_PARSE_DEPTH`] (overridable through
//! [`ParseOpt::max_depth`]); the lexer also caps input size and token count.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![forbid(unsafe_code)]

mod ddl;
mod dml;
mod error;
mod expr;
mod from;
mod lexer;
mod outer_join;
mod outer_mark;
mod parser;
mod query;
mod sql_type;
mod stmt;

pub use error::{ParseError, Result};
pub use parser::{ENGINE, MAX_PARSE_DEPTH, OracleParser, ParseOpt, QUOTE_STYLE, parse_native};
