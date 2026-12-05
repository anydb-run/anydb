//! PL/pgSQL compiler and interpreter for PostgreSQL 19.
//!
//! A `CREATE FUNCTION ... LANGUAGE plpgsql` body is compiled once into a
//! per-core cached plan and then run on the owning `hio` reactor. Variable
//! slots are indexed at compile time, so a statement reads its locals straight
//! out of one `Vec<OwnedDatum>` without name lookup.
//!
//! A `BEGIN ... EXCEPTION` block pushes an implicit savepoint on entry. When it
//! catches an error it drops only its own writes and newly acquired pessimistic
//! locks, restores the outer transaction to a usable state, and fills
//! `GET STACKED DIAGNOSTICS`.
//!
//! The crate depends only on `core/base`, `db/pg/parser` and `hio_slab`, so this
//! Wave 8 worker stays inside this directory.

mod ast;
mod cache;
mod compile;
mod error;
mod exec;
mod host;
mod inline;
mod ir;
mod lex;
mod parse;
mod value;

pub use ast::{
  BlockAst, ExprAst, FunctionAst, FunctionKind, ParamAst, ParamMode, RaiseLevel, RaiseOption,
  ReturnAst, SqlAst, SqlPiece, Stmt, Volatility,
};
pub use cache::{FnCache, key_for_oid, key_for_source};
pub use compile::compile_function;
pub use error::{
  Diag, Error, Result, SQLSTATE_ASSERT_FAILURE, SQLSTATE_CASE_NOT_FOUND, SQLSTATE_NO_DATA_FOUND,
  SQLSTATE_NULL_VALUE_NOT_ALLOWED, SQLSTATE_RAISE_EXCEPTION, SQLSTATE_TOO_MANY_ROWS,
  condition_sqlstate, is_txn_failure, sqlstate_match,
};
pub use exec::{CallCfg, CallResult, Record, invoke, invoke_do, invoke_trigger};
pub use host::{ColumnDesc, Notice, NoticeLevel, PlSqlHost, SqlOutcome, format_raise};
pub use inline::{CallGraph, FnProfile, InlineBlocker, InlineEligibility};
pub use ir::{CompiledFunction, ExprNode, Instr, Place, RetKind, SlotDef, SlotKind, SqlSpec};
pub use parse::{parse_body, parse_do, parse_function};

/// Parses and compiles one `CREATE FUNCTION` / `CREATE PROCEDURE` statement.
pub fn compile_create(src: &str) -> Result<CompiledFunction> {
  let ast = parse_function(src)?;
  compile_function(&ast, src)
}

/// Parses and compiles one anonymous `DO` block.
pub fn compile_do_block(src: &str) -> Result<CompiledFunction> {
  let ast = parse_do(src)?;
  compile_function(&ast, src)
}

/// Parses and compiles a bare PL/pgSQL body.
///
/// This is the form used by the catalog when it stores only the body text.
pub fn compile_body(src: &str) -> Result<CompiledFunction> {
  let ast = parse_body(src)?;
  let header = FunctionAst {
    name: String::new(),
    kind: FunctionKind::Do,
    param_li: Vec::new(),
    ret: ReturnAst::Void,
    lang: String::from("plpgsql"),
    volatility: Volatility::Volatile,
    strict: false,
    security_definer: false,
    set_guc: false,
    body: ast,
    body_src: src.to_owned(),
  };
  compile_function(&header, src)
}
