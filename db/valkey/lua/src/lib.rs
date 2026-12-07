//! Pure Rust, zero-C Lua 5.1 runtime for Valkey scripts.
//!
//! `anydb_valkey_lua` never links `mlua` or the C Lua interpreter. A loaded
//! script keeps its source in an `hio_buf` allocation and executes on a
//! stack-based `!Send` interpreter bounded by an instruction quota and the
//! caller's abort token.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod chunk;
mod error;
mod value;
mod vm;

pub use chunk::LuaChunk;
pub use error::{Error, Result};
pub use value::{LuaTable, LuaValue};
pub use vm::{DEFAULT_INSTR_BUDGET, Instr, LuaProto, LuaVm, MAX_CONST, MAX_STACK};
