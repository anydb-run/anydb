use anydb_valkey_lua::{LuaKey, LuaTable, LuaValue, ScriptReply};
use anydb_valkey_proto::{RespFrame, RespVersion};

fn field(raw: &str, value: LuaValue) -> LuaValue {
  let mut table = LuaTable::new();
  table.set(raw, value);
  LuaValue::Table(Box::new(table))
}

fn array(item_li: Vec<LuaValue>) -> LuaValue {
  LuaValue::Table(Box::new(LuaTable::from_array(item_li)))
}

#[test]
fn script_values_project_to_valkey_replies() {
  assert_eq!(
    LuaValue::Nil.to_reply(RespVersion::Resp2),
    ScriptReply::NullBulk
  );
  assert_eq!(
    LuaValue::Nil.to_reply(RespVersion::Resp3),
    ScriptReply::Null
  );
  assert_eq!(
    LuaValue::Bool(false).to_reply(RespVersion::Resp2),
    ScriptReply::NullBulk
  );
  assert_eq!(
    LuaValue::Bool(true).to_reply(RespVersion::Resp2),
    ScriptReply::Integer(1)
  );
  assert_eq!(
    LuaValue::Number(3.9).to_reply(RespVersion::Resp2),
    ScriptReply::Integer(3)
  );
  assert_eq!(
    LuaValue::bytes(b"a\0b").to_reply(RespVersion::Resp2),
    ScriptReply::Bulk(b"a\0b".to_vec())
  );
  assert_eq!(
    field("err", LuaValue::text("boom")).to_reply(RespVersion::Resp2),
    ScriptReply::Error(b"boom".to_vec())
  );
  assert_eq!(
    field("ok", LuaValue::text("OK")).to_reply(RespVersion::Resp2),
    ScriptReply::Simple(b"OK".to_vec())
  );
  let projected =
    array(vec![LuaValue::Number(1.0), LuaValue::text("two")]).to_reply(RespVersion::Resp2);
  assert_eq!(
    projected,
    ScriptReply::Array(vec![
      ScriptReply::Integer(1),
      ScriptReply::Bulk(b"two".to_vec())
    ])
  );
  let RespFrame::Array(Some(item_li)) = projected.as_frame() else {
    panic!("array frame");
  };
  assert_eq!(
    item_li,
    vec![RespFrame::Integer(1), RespFrame::Bulk(Some(b"two"))]
  );
}

#[test]
fn replies_project_to_script_values() {
  assert_eq!(
    LuaValue::from_reply(&ScriptReply::NullBulk, RespVersion::Resp2),
    LuaValue::Bool(false)
  );
  assert_eq!(
    LuaValue::from_reply(&ScriptReply::Integer(7), RespVersion::Resp2),
    LuaValue::Number(7.0)
  );
  assert_eq!(
    LuaValue::from_reply(&ScriptReply::Bulk(b"x".to_vec()), RespVersion::Resp2),
    LuaValue::bytes(b"x")
  );
  let value = LuaValue::from_reply(&ScriptReply::Simple(b"OK".to_vec()), RespVersion::Resp2);
  let LuaValue::Table(table) = value else {
    panic!("status must become a table");
  };
  assert_eq!(table.get("ok"), Some(&LuaValue::text("OK")));

  let value = LuaValue::from_reply(&ScriptReply::Error(b"bad".to_vec()), RespVersion::Resp2);
  let LuaValue::Table(table) = value else {
    panic!("error must become a table");
  };
  assert_eq!(table.get("err"), Some(&LuaValue::text("bad")));

  let value = LuaValue::from_reply(
    &ScriptReply::Array(vec![ScriptReply::Integer(4), ScriptReply::Integer(5)]),
    RespVersion::Resp2,
  );
  let LuaValue::Table(table) = value else {
    panic!("array must become a table");
  };
  assert_eq!(table.array_len(), 2);
  assert_eq!(
    table.get_key(&LuaKey::number(2.0)),
    Some(&LuaValue::Number(5.0))
  );
}

#[test]
fn resp3_aggregates_and_cjson_null_keep_their_shape() {
  use hio_sync::AbortSource;

  let value = LuaValue::from_reply(
    &ScriptReply::Map(vec![(
      ScriptReply::Bulk(b"k".to_vec()),
      ScriptReply::Integer(1),
    )]),
    RespVersion::Resp3,
  );
  let LuaValue::Table(table) = value else {
    panic!("map must become a {{ map = ... }} table in RESP3");
  };
  let Some(LuaValue::Table(inner)) = table.get("map") else {
    panic!("RESP3 map must sit under field 'map'");
  };
  assert_eq!(inner.get("k"), Some(&LuaValue::Number(1.0)));

  assert_eq!(
    LuaValue::Bool(true).to_reply(RespVersion::Resp3),
    ScriptReply::Bool(true)
  );
  assert_eq!(
    LuaValue::Bool(false).to_reply(RespVersion::Resp3),
    ScriptReply::Bool(false)
  );
  assert_eq!(
    LuaValue::Null.to_reply(RespVersion::Resp3),
    ScriptReply::Null
  );
  assert_eq!(
    LuaValue::Null.to_reply(RespVersion::Resp2),
    ScriptReply::NullBulk
  );
  assert_eq!(
    LuaValue::from_reply(&ScriptReply::Null, RespVersion::Resp3),
    LuaValue::Nil
  );
  assert_eq!(
    LuaValue::from_reply(&ScriptReply::Null, RespVersion::Resp2),
    LuaValue::Bool(false)
  );

  // Double / big_number / verbatim / set round-trips under RESP3.
  let verb = ScriptReply::Verbatim(b"txt:hi".to_vec());
  assert_eq!(
    LuaValue::from_reply(&verb, RespVersion::Resp3).to_reply(RespVersion::Resp3),
    verb
  );
  assert_eq!(
    LuaValue::from_reply(&verb, RespVersion::Resp2),
    LuaValue::text("hi")
  );
  let dbl = ScriptReply::Double(2.5);
  assert_eq!(
    LuaValue::from_reply(&dbl, RespVersion::Resp3).to_reply(RespVersion::Resp3),
    dbl
  );
  let big = ScriptReply::BigNumber(b"12345678901234567890".to_vec());
  assert_eq!(
    LuaValue::from_reply(&big, RespVersion::Resp3).to_reply(RespVersion::Resp3),
    big
  );

  // Verify `cjson.null` survives inside Lua array return values & `setresp` validates args.
  let abort = AbortSource::new();
  let mut vm = new_vm();
  let row = vm
    .eval_sync(
      b"redis.setresp(3) return {1, cjson.null, true, false}",
      &abort.token(),
    )
    .expect("eval with cjson.null");
  assert_eq!(vm.resp_version(), RespVersion::Resp3);
  assert_eq!(
    row.to_reply(vm.resp_version()),
    ScriptReply::Array(vec![
      ScriptReply::Integer(1),
      ScriptReply::Null,
      ScriptReply::Bool(true),
      ScriptReply::Bool(false),
    ])
  );
  // Next invocation must reset cleanly to RESP2.
  let next = vm
    .eval_sync(b"return {true, false}", &abort.token())
    .expect("eval");
  assert_eq!(vm.resp_version(), RespVersion::Resp2);
  assert_eq!(
    next.to_reply(vm.resp_version()),
    ScriptReply::Array(vec![ScriptReply::Integer(1), ScriptReply::NullBulk])
  );

  assert!(
    vm.eval_sync(b"server.setresp()", &abort.token())
      .unwrap_err()
      .to_string()
      .contains("requires one argument")
  );
  assert!(
    vm.eval_sync(b"redis.setresp(4)", &abort.token())
      .unwrap_err()
      .to_string()
      .contains("RESP version must be 2 or 3.")
  );
}

#[test]
fn setresp_switches_both_ways_and_accepts_numeric_text() {
  use hio_sync::AbortSource;

  let abort = AbortSource::new();
  let mut vm = new_vm();
  let row = vm
    .eval_sync(
      b"redis.setresp(3) redis.setresp(2) return {true, false}",
      &abort.token(),
    )
    .expect("downgrade inside one call");
  assert_eq!(vm.resp_version(), RespVersion::Resp2);
  assert_eq!(
    row.to_reply(vm.resp_version()),
    ScriptReply::Array(vec![ScriptReply::Integer(1), ScriptReply::NullBulk])
  );

  let flag = vm
    .eval_sync(
      b"server.setresp(2) server.setresp(3) return true",
      &abort.token(),
    )
    .expect("upgrade inside one call");
  assert_eq!(vm.resp_version(), RespVersion::Resp3);
  assert_eq!(flag.to_reply(vm.resp_version()), ScriptReply::Bool(true));

  // Numeric text follows `script_lua.c:1490` and switches like a number.
  vm.eval_sync(b"redis.setresp('3') return 1", &abort.token())
    .expect("numeric text upgrade");
  assert_eq!(vm.resp_version(), RespVersion::Resp3);
  vm.eval_sync(b"server.setresp('2') return 1", &abort.token())
    .expect("numeric text downgrade");
  assert_eq!(vm.resp_version(), RespVersion::Resp2);
}

#[test]
fn multi_line_status_error_and_big_number_are_cleaned() {
  use hio_sync::AbortSource;

  let abort = AbortSource::new();
  let mut vm = new_vm();
  let ok = vm
    .eval_sync(b"return { ok = 'a\\r\\nb' }", &abort.token())
    .expect("ok table");
  assert_eq!(
    ok.to_reply(vm.resp_version()),
    ScriptReply::Simple(b"a  b".to_vec())
  );
  let err = vm
    .eval_sync(b"return { err = 'c\\nd' }", &abort.token())
    .expect("err table");
  assert_eq!(
    err.to_reply(vm.resp_version()),
    ScriptReply::Error(b"c d".to_vec())
  );
  let big = vm
    .eval_sync(
      b"redis.setresp(3) return { big_number = '1\\r\\n2' }",
      &abort.token(),
    )
    .expect("big number table");
  assert_eq!(
    big.to_reply(vm.resp_version()),
    ScriptReply::BigNumber(b"1  2".to_vec())
  );
}

#[test]
fn integer_and_boolean_keys_round_trip_through_map_and_set() {
  let map = ScriptReply::Map(vec![
    (ScriptReply::Bool(true), ScriptReply::Integer(1)),
    (ScriptReply::Integer(7), ScriptReply::Integer(2)),
    (ScriptReply::Bulk(b"k".to_vec()), ScriptReply::Integer(3)),
  ]);
  let ScriptReply::Map(pair_li) =
    LuaValue::from_reply(&map, RespVersion::Resp3).to_reply(RespVersion::Resp3)
  else {
    panic!("map must stay a map");
  };
  // The Lua table is unordered, so compare entries without relying on order.
  assert_eq!(pair_li.len(), 3);
  for pair in [
    (ScriptReply::Bool(true), ScriptReply::Integer(1)),
    (ScriptReply::Integer(7), ScriptReply::Integer(2)),
    (ScriptReply::Bulk(b"k".to_vec()), ScriptReply::Integer(3)),
  ] {
    assert!(pair_li.contains(&pair), "missing map entry {pair:?}");
  }

  let set = ScriptReply::Set(vec![ScriptReply::Integer(7), ScriptReply::Bool(false)]);
  let ScriptReply::Set(item_li) =
    LuaValue::from_reply(&set, RespVersion::Resp3).to_reply(RespVersion::Resp3)
  else {
    panic!("set must stay a set");
  };
  assert_eq!(item_li.len(), 2);
  assert!(item_li.contains(&ScriptReply::Integer(7)));
  assert!(item_li.contains(&ScriptReply::Bool(false)));
}

use core::{
  future::{Future as ShimFuture, ready as shim_ready},
  pin::pin as shim_pin,
  task::{Context as ShimCtx, Poll as ShimPoll, Waker as ShimWaker},
};

use anydb_valkey_lua::{
  Error as ShimLuaError, LuaHost as ShimLuaHost, LuaVm as ShimVm, Result as ShimResult,
};
use hio_sync::AbortToken as ShimAbort;

struct NullHost;

impl ShimLuaHost for NullHost {
  fn call(
    &mut self,
    _cmd: &[u8],
    _arg_li: &[LuaValue],
  ) -> impl ShimFuture<Output = ShimResult<LuaValue>> + '_ {
    shim_ready(Err(ShimLuaError::Runtime("redis.call is not available")))
  }

  fn pcall(
    &mut self,
    _cmd: &[u8],
    _arg_li: &[LuaValue],
  ) -> impl ShimFuture<Output = ShimResult<LuaValue>> + '_ {
    shim_ready(Err(ShimLuaError::Runtime("redis.pcall is not available")))
  }

  fn log(&mut self, _level: i32, _msg: &[u8]) {}
}

fn new_vm() -> ShimVm<NullHost> {
  ShimVm::with_host(NullHost)
}

fn block_on<F: ShimFuture>(future: F) -> F::Output {
  let mut future = shim_pin!(future);
  let waker = ShimWaker::noop();
  let mut cx = ShimCtx::from_waker(waker);
  loop {
    match future.as_mut().poll(&mut cx) {
      ShimPoll::Ready(value) => return value,
      ShimPoll::Pending => {}
    }
  }
}

trait EvalExt {
  fn eval_sync(&mut self, src: &[u8], abort: &ShimAbort) -> ShimResult<LuaValue>;
}

impl<H: ShimLuaHost> EvalExt for ShimVm<H> {
  fn eval_sync(&mut self, src: &[u8], abort: &ShimAbort) -> ShimResult<LuaValue> {
    block_on(ShimVm::eval(self, src, abort))
  }
}
