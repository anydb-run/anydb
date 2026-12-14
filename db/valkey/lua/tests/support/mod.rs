//! Shared host double and async driver for the Lua VM integration tests.

use core::future::{Future, ready};

use anydb_valkey_lua::{Error, LuaHost, LuaValue, LuaVm, Result};
use hio::MockRuntime;

/// Host that rejects every `redis.call` and `redis.pcall`.
pub struct NullHost;

impl LuaHost for NullHost {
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

/// Builds one VM backed by [`NullHost`].
pub fn new_vm() -> LuaVm<NullHost> {
  LuaVm::with_host(NullHost)
}

/// Drives one VM future on the deterministic hio mock runtime.
pub fn block_on<F: Future>(future: F) -> F::Output {
  MockRuntime::new().expect("mock runtime").block_on(future)
}
