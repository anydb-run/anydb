//! Native builtins and the standard library installation.

mod base;
mod bit;
mod cjson;
mod format;
mod math;
mod msgpack;
mod pattern;
mod redis;
mod string;
mod struct_pack;
mod table;

use std::rc::Rc;

use super::{Ctx, coroutine::invoke as coroutine_invoke, value_internal};
use crate::{
  Error, Result,
  builtin::Native,
  host::AsyncLuaHostSpi,
  rt::{Key, Table, TableRef, Thread, Value},
  value::{LuaKey, LuaTable, LuaValue},
};

/// Installs the standard libraries and returns the string metatable.
pub(super) fn install_global(global: &TableRef) -> Option<TableRef> {
  let math = Table::new_shared();
  math::install(&math);
  let string_lib = Table::new_shared();
  string::install(&string_lib);
  let table_lib = Table::new_shared();
  table::install(&table_lib);
  let co_lib = Table::new_shared();
  install_pair(&co_lib, "create", Native::CoroutineCreate);
  install_pair(&co_lib, "resume", Native::CoroutineResume);
  install_pair(&co_lib, "yield", Native::CoroutineYield);
  install_pair(&co_lib, "status", Native::CoroutineStatus);
  install_pair(&co_lib, "running", Native::CoroutineRunning);
  let redis = Table::new_shared();
  redis::install(&redis);
  let bit_lib = Table::new_shared();
  bit::install(&bit_lib);
  let msgpack = Table::new_shared();
  msgpack::install(&msgpack);
  let struct_lib = Table::new_shared();
  struct_pack::install(&struct_lib);
  let cjson_lib = Table::new_shared();
  cjson::install(&cjson_lib);
  let str_meta = Table::new_shared();
  str_meta.borrow_mut().raw_set(
    Key::Str(Rc::from(b"__index".as_slice())),
    Value::Table(Rc::clone(&string_lib)),
  );
  {
    let mut table = global.borrow_mut();
    for &(name, native) in base::ENTRY_LI {
      table.raw_set(Key::Str(Rc::from(name.as_bytes())), Value::Native(native));
    }
    table.raw_set(Key::Str(Rc::from(b"math".as_slice())), Value::Table(math));
    table.raw_set(
      Key::Str(Rc::from(b"string".as_slice())),
      Value::Table(string_lib),
    );
    table.raw_set(
      Key::Str(Rc::from(b"table".as_slice())),
      Value::Table(table_lib),
    );
    table.raw_set(
      Key::Str(Rc::from(b"coroutine".as_slice())),
      Value::Table(co_lib),
    );
    // Valkey 9 exposes the shared command/registry table as both `server` and `redis`.
    table.raw_set(
      Key::Str(Rc::from(b"server".as_slice())),
      Value::Table(Rc::clone(&redis)),
    );
    table.raw_set(Key::Str(Rc::from(b"redis".as_slice())), Value::Table(redis));
    table.raw_set(Key::Str(Rc::from(b"bit".as_slice())), Value::Table(bit_lib));
    table.raw_set(
      Key::Str(Rc::from(b"cmsgpack".as_slice())),
      Value::Table(msgpack),
    );
    table.raw_set(
      Key::Str(Rc::from(b"struct".as_slice())),
      Value::Table(struct_lib),
    );
    table.raw_set(
      Key::Str(Rc::from(b"cjson".as_slice())),
      Value::Table(cjson_lib),
    );
    table.raw_set(
      Key::Str(Rc::from(b"_VERSION".as_slice())),
      Value::Str(Rc::from(b"Lua 5.1".as_slice())),
    );
    table.raw_set(
      Key::Str(Rc::from(b"KEYS".as_slice())),
      Value::Table(Table::new_shared()),
    );
    table.raw_set(
      Key::Str(Rc::from(b"ARGV".as_slice())),
      Value::Table(Table::new_shared()),
    );
  }
  let meta = Table::new_shared();
  meta.borrow_mut().raw_set(
    Key::Str(Rc::from(b"__newindex".as_slice())),
    Value::Native(Native::GlobalGuard),
  );
  global.borrow_mut().set_meta(Some(meta));
  Some(str_meta)
}

fn install_pair(table: &TableRef, name: &str, native: Native) {
  table
    .borrow_mut()
    .raw_set(Key::Str(Rc::from(name.as_bytes())), Value::Native(native));
}

pub(super) fn arg(arg_li: &[Value], idx: usize) -> Value {
  arg_li.get(idx).cloned().unwrap_or_default()
}

pub(super) fn number_arg(arg_li: &[Value], idx: usize) -> Result<f64> {
  arg(arg_li, idx)
    .to_number()
    .ok_or(Error::Runtime("number expected"))
}

pub(super) fn bytes_arg(arg_li: &[Value], idx: usize) -> Result<Vec<u8>> {
  arg(arg_li, idx)
    .to_bytes()
    .ok_or(Error::Runtime("string expected"))
}

pub(super) fn table_arg(arg_li: &[Value], idx: usize) -> Result<TableRef> {
  match arg(arg_li, idx) {
    Value::Table(table) => Ok(table),
    _ => Err(Error::Runtime("table expected")),
  }
}

pub(super) fn string_value(raw: Vec<u8>) -> Value {
  Value::Str(Rc::from(raw))
}

pub(super) fn error_value(err: &Error) -> Value {
  match err {
    Error::RaisedValue(raw) => value_internal(raw),
    _ => string_value(format!("{err}").into_bytes()),
  }
}

/// Runs one native builtin.
pub(super) fn invoke_native<H: AsyncLuaHostSpi>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  native: Native,
  arg_li: &[Value],
) -> Result<Vec<Value>> {
  if let Some(out) = coroutine_invoke(thread, ctx, native, arg_li)? {
    return Ok(out);
  }
  if let Some(out) = base::invoke(thread, ctx, native, arg_li)? {
    return Ok(out);
  }
  if let Some(out) = math::invoke(ctx, native, arg_li)? {
    return Ok(out);
  }
  if let Some(out) = string::invoke(thread, ctx, native, arg_li)? {
    return Ok(out);
  }
  if let Some(out) = table::invoke(thread, ctx, native, arg_li)? {
    return Ok(out);
  }
  if let Some(out) = bit::invoke(native, arg_li)? {
    return Ok(out);
  }
  if let Some(out) = msgpack::invoke(native, arg_li)? {
    return Ok(out);
  }
  if let Some(out) = struct_pack::invoke(native, arg_li)? {
    return Ok(out);
  }
  if let Some(out) = cjson::invoke(ctx, native, arg_li)? {
    return Ok(out);
  }
  if let Some(out) = redis::invoke(thread, ctx, native, arg_li)? {
    return Ok(out);
  }
  Err(Error::Runtime("unknown native builtin"))
}

/// Builds the host `{ err = text }` table used by `redis.pcall`.
pub(super) fn err_table(raw: &[u8]) -> Value {
  let mut table = LuaTable::new();
  table.set_key(LuaKey::text(b"err"), LuaValue::bytes(raw));
  Value::from_public(&LuaValue::Table(Box::new(table)))
}
