//! Pure Rust, zero-C Lua 5.1 runtime for Valkey scripts.
//!
//! `anydb_valkey_lua` never links `mlua` or the C Lua interpreter. The lexer,
//! parser and register compiler are pure Rust, and a loaded script keeps its
//! source in an `hio_buf` allocation while it executes on a `!Send` frame VM
//! bounded by an instruction quota, an abort token and an optional deadline.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod ast;
mod builtin;
mod chunk;
mod compile;
mod error;
mod host;
mod lexer;
mod parser;
mod proto;
mod rt;
mod value;
mod vm;

pub use chunk::LuaChunk;
pub use error::{Error, Result};
pub use host::{LuaHostSpi, NoopLuaHost};
pub use proto::{
  DEFAULT_INSTR_BUDGET, Instr, LuaProto, MAX_CALL_DEPTH, MAX_CONST, MAX_STACK, MULTI, UpDesc,
};
pub use value::{LuaTable, LuaValue};
pub use vm::LuaVm;

/// Compiles one Lua 5.1 source chunk into its top-level prototype.
pub fn compile_source(src: &[u8]) -> Result<LuaProto> {
  let body = parser::parse_chunk(src)?;
  compile::compile(&body)
}
