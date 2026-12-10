//! Read-only shared prototype regressions.

use anydb_valkey_lua::{LuaValue, LuaVm, Result, SharedLuaEnv};
use hio_sync::AbortSource;

mod support;
pub use support::{NullHost, block_on, new_vm};

fn eval(vm: &mut LuaVm<NullHost>, src: &str) -> Result<LuaValue> {
  let source = AbortSource::new();
  block_on(vm.eval(src.as_bytes(), &source.token()))
}

#[test]
fn writes_to_the_shared_prototype_are_rejected() {
  let mut vm = new_vm();
  for src in [
    "setmetatable(_G, nil)",
    "rawset(_G, 'leak', 1)",
    "math.abs = nil",
    "string.byte = nil",
    "redis.call = nil",
    "server.call = nil",
    "cjson.encode = nil",
    "_G.leak = 1",
    "leak = 1",
  ] {
    assert!(eval(&mut vm, src).is_err(), "must reject: {src}");
  }
}

#[test]
fn every_library_stays_intact_after_the_attacks() {
  let mut vm = new_vm();
  for src in [
    "setmetatable(_G, nil)",
    "rawset(_G, 'leak', 1)",
    "math.abs = nil",
    "string.byte = nil",
    "redis.call = nil",
  ] {
    assert!(eval(&mut vm, src).is_err(), "must reject: {src}");
  }
  let out = eval(
    &mut vm,
    "local names = {'abs', 'floor', 'max'} \
     local ok = type(math.abs) == 'function' and type(math.floor) == 'function' \
       and type(math.max) == 'function' \
     for _, name in ipairs(names) do ok = ok and type(math[name]) == 'function' end \
     return ok and type(string.byte) == 'function' and type(string.format) == 'function' \
       and type(redis.call) == 'function' and type(server.call) == 'function' \
       and type(cjson.encode) == 'function' and rawget(_G, 'leak') == nil and 1 or 0",
  )
  .expect("library check");
  assert_eq!(out, LuaValue::Number(1.0));
}

#[test]
fn shared_prototypes_keep_scripts_isolated() {
  let shared = SharedLuaEnv::new();
  let mut first = LuaVm::with_shared_env(&shared, NullHost);
  let mut second = LuaVm::with_shared_env(&shared, NullHost);
  first.set_global("counter", LuaValue::Number(1.0));
  assert_eq!(
    eval(&mut first, "counter = counter + 1 return counter").expect("first write"),
    LuaValue::Number(2.0)
  );
  assert_eq!(
    eval(
      &mut first,
      "cjson.encode_empty_table_as_array = true return cjson.encode({})"
    )
    .expect("cjson option"),
    LuaValue::text("[]")
  );
  assert_eq!(
    eval(
      &mut second,
      "return counter == nil and cjson.encode({}) == '{}' and type(math.abs) == 'function' and 1 or 0",
    )
    .expect("second script"),
    LuaValue::Number(1.0)
  );
}

#[test]
fn writable_script_tables_still_accept_writes() {
  let mut vm = new_vm();
  assert_eq!(
    eval(&mut vm, "local t = {} t.x = 1 t[2] = 2 return t.x + t[2]").expect("writable table"),
    LuaValue::Number(3.0)
  );
  assert_eq!(
    eval(&mut vm, "local t = {1, 2} table.insert(t, 3) return #t").expect("table.insert"),
    LuaValue::Number(3.0)
  );
}
