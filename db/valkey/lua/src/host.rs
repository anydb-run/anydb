//! Cooperative async host bridge for `redis.call` and friends.
//!
//! The VM owns one concrete host, never a trait object, and stays `!Send` with
//! the rest of the runtime. `execute_async` suspends at a [`HostCall`] while
//! the engine awaits the storage command, then resumes the exact register
//! window that issued it.

use core::{
  future::{Future, ready},
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_valkey_proto::RespVersion;

use crate::{Error, Result, value::LuaValue};

/// One command suspended on the async host.
#[derive(Debug)]
pub struct HostCall {
  /// Uppercased command name bytes.
  pub cmd: Vec<u8>,
  /// Command arguments in Lua form.
  pub arg_li: Vec<LuaValue>,
  /// Whether the script used `redis.pcall`.
  pub is_pcall: bool,
  /// Destination register of the call result.
  pub dst: u32,
  /// Result count operand of the call instruction.
  pub retc: u32,
}

/// Host services exposed to a Lua script.
pub trait AsyncLuaHostSpi {
  /// Runs one command and propagates its error to the script.
  fn call(
    &mut self,
    cmd: &[u8],
    arg_li: &[LuaValue],
  ) -> impl Future<Output = Result<LuaValue>> + '_;
  /// Runs one command and returns its error as a Lua value.
  fn pcall(
    &mut self,
    cmd: &[u8],
    arg_li: &[LuaValue],
  ) -> impl Future<Output = Result<LuaValue>> + '_;
  /// Records one script log line.
  fn log(&mut self, level: i32, msg: &[u8]);
  /// Updates the active RESP dialect requested by `redis.setresp` / `server.setresp`.
  fn set_resp(&mut self, _version: RespVersion) {}
}

/// Host used when a script does not need engine callbacks.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopLuaHost;

impl AsyncLuaHostSpi for NoopLuaHost {
  fn call(
    &mut self,
    _cmd: &[u8],
    _arg_li: &[LuaValue],
  ) -> impl Future<Output = Result<LuaValue>> + '_ {
    ready(Err(Error::Runtime("redis.call is not available")))
  }

  fn pcall(
    &mut self,
    _cmd: &[u8],
    _arg_li: &[LuaValue],
  ) -> impl Future<Output = Result<LuaValue>> + '_ {
    ready(Err(Error::Runtime("redis.pcall is not available")))
  }

  fn log(&mut self, _level: i32, _msg: &[u8]) {}
}

/// Drives one immediately-ready future to completion.
///
/// Synchronous entry points only accept hosts whose futures never suspend;
/// the async driver is the path real storage commands use.
pub(super) fn wait_ready<F: Future>(future: F) -> F::Output {
  let mut future = pin!(future);
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  loop {
    if let Poll::Ready(value) = future.as_mut().poll(&mut cx) {
      return value;
    }
  }
}
