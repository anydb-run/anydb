//! Static host callback boundary for `redis.call` style commands.
//!
//! The trait is resolved at compile time: the VM owns one concrete `H`, never
//! a trait object, and stays `!Send` with the rest of the runtime.

use crate::{Error, Result, value::LuaValue};

/// Host services exposed to a Lua script.
pub trait LuaHostSpi {
  /// Runs one command and propagates its error to the script.
  fn call(&mut self, cmd: &str, arg_li: &[LuaValue]) -> Result<LuaValue>;
  /// Runs one command and returns its error as a Lua value.
  fn pcall(&mut self, cmd: &str, arg_li: &[LuaValue]) -> Result<LuaValue>;
  /// Records one script log line.
  fn log(&mut self, level: i32, msg: &str);
  /// Hashes bytes for `redis.sha1hex`.
  fn sha1hex(&mut self, raw: &[u8]) -> Result<Box<str>>;
}

/// Host used when a script does not need engine callbacks.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopLuaHost;

impl LuaHostSpi for NoopLuaHost {
  fn call(&mut self, _cmd: &str, _arg_li: &[LuaValue]) -> Result<LuaValue> {
    Err(Error::Runtime("redis.call is not available"))
  }

  fn pcall(&mut self, _cmd: &str, _arg_li: &[LuaValue]) -> Result<LuaValue> {
    Err(Error::Runtime("redis.pcall is not available"))
  }

  fn log(&mut self, _level: i32, _msg: &str) {}

  fn sha1hex(&mut self, _raw: &[u8]) -> Result<Box<str>> {
    Err(Error::Runtime("redis.sha1hex is not available"))
  }
}
