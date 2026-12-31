//! Pure Rust, zero-C Lua 5.1 runtime for Valkey scripts.
//!
//! `anydb_valkey_lua` never links `mlua` or the C Lua interpreter. The lexer,
//! parser and register compiler are pure Rust, and a loaded script keeps its
//! source in an `hio_buf` allocation while it executes on a `!Send` frame VM
//! bounded by an instruction quota, an abort token and an optional deadline.
//!
//! Strings are raw byte slices end to end, so embedded `NUL` and non-UTF-8
//! payloads survive `KEYS`/`ARGV`, `cmsgpack`, `struct` and every return path.

#![cfg_attr(docsrs, feature(doc_cfg))]

use std::{rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;

mod active_call;
mod ast;
mod builtin;
mod compile;
mod error;
mod host;
mod invalidation;
mod lexer;
mod library;
mod parser;
mod proto;
mod registry;
mod reply;
mod rt;
mod script_store;
mod value;
mod vm;

pub use active_call::{ActiveCallGuard, ActiveCallInfo, ActiveCallKind, KillOutcome};
pub use ast::{Expr, Stmt};
pub use error::{Error, Result};
pub use host::{HostCall, LuaHost};
pub use proto::{
  DEFAULT_INSTR_BUDGET, Instr, LuaProto, MAX_CALL_DEPTH, MAX_CONST, MAX_STACK, MULTI, UpDesc,
};
pub use registry::{
  CompiledLibrary, FcallArgs, FunctionInfo, FunctionRegistry, ScriptStore, bind_args,
  function_compile_cnt, function_name_alloc_cnt,
};
pub use reply::{ScriptReply, clean_line, error_table};
pub use rt::recycled_table_cnt;
pub use value::{LuaKey, LuaTable, LuaValue};
pub use vm::{ExecState, LuaVm, SharedLuaEnv};

/// Compiles one Lua 5.1 source chunk into its shared top-level prototype.
pub fn compile_source(src: &[u8]) -> Result<Rc<LuaProto>> {
  compile_with_timeout(src, TimeoutBudget::empty())
}

/// Compiles a script under the same deadline as its subsequent execution.
pub fn compile_with_timeout(src: &[u8], timeout: TimeoutBudget) -> Result<Rc<LuaProto>> {
  let body = parser::parse_chunk(src, timeout)?;
  let proto = compile::compile(&body, timeout)?;
  checkpoint(timeout)?;
  Ok(Rc::new(proto))
}

#[inline]
fn checkpoint(timeout: TimeoutBudget) -> anydb_base::Result<()> {
  if timeout != TimeoutBudget::empty() {
    timeout.check(Instant::now())?;
  }
  Ok(())
}
