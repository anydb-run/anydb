use std::rc::Rc;

use anydb_valkey_lua::{Error, LuaProto, LuaValue, MAX_STACK, compile_source};
use hio_sync::AbortSource;

fn abort() -> (AbortSource, hio_sync::AbortToken) {
  let source = AbortSource::new();
  let token = source.token();
  (source, token)
}

#[test]
fn parse_nesting_is_bounded() {
  let mut src = String::from("return ");
  for _ in 0..400 {
    src.push('(');
  }
  src.push('1');
  for _ in 0..400 {
    src.push(')');
  }
  assert!(compile_source(src.as_bytes()).is_err());
}

#[test]
fn register_count_is_bounded_at_compile_time() {
  let mut src = String::from("local ");
  for idx in 0..(MAX_STACK + 10) {
    if idx > 0 {
      src.push(',');
    }
    src.push('v');
    src.push_str(&idx.to_string());
  }
  src.push_str(" return 1");
  assert!(matches!(
    compile_source(src.as_bytes()),
    Err(Error::StackOverflow)
  ));
}

#[test]
fn call_depth_is_bounded() {
  let (_source, token) = abort();
  let proto = compile_source(b"local function f() return f() end return f()").expect("compile");
  let mut vm = new_vm();
  assert!(matches!(
    block_on(vm.execute(&proto, &token)),
    Err(Error::StackOverflow)
  ));
}

#[test]
fn oversized_proto_is_rejected_before_execution() {
  let (_source, token) = abort();
  let proto = Rc::new(LuaProto::new(vec![], Vec::new(), MAX_STACK + 1));
  let mut vm = new_vm();
  assert!(matches!(
    block_on(vm.execute(&proto, &token)),
    Err(Error::StackOverflow)
  ));
}

#[test]
fn empty_proto_is_rejected() {
  let (_source, token) = abort();
  let proto = Rc::new(LuaProto::new(vec![], Vec::new(), 1));
  let mut vm = new_vm();
  assert!(matches!(
    block_on(vm.execute(&proto, &token)),
    Err(Error::Runtime(_))
  ));
}

#[test]
fn constant_table_limit_is_enforced() {
  let mut src = String::from("return ");
  for idx in 0..1200 {
    if idx > 0 {
      src.push_str(" .. ");
    }
    src.push_str(&format!("'{idx}'"));
  }
  assert!(compile_source(src.as_bytes()).is_err());
  let _ = LuaValue::Nil;
}

mod support;
pub use support::{NullHost, block_on, new_vm};
