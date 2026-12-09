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
  use anydb_valkey_lua::LuaVm;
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
  let mut vm = LuaVm::new();
  let row = vm
    .eval(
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
    .eval(b"return {true, false}", &abort.token())
    .expect("eval");
  assert_eq!(vm.resp_version(), RespVersion::Resp2);
  assert_eq!(
    next.to_reply(vm.resp_version()),
    ScriptReply::Array(vec![ScriptReply::Integer(1), ScriptReply::NullBulk])
  );

  assert!(
    vm.eval(b"server.setresp()", &abort.token())
      .unwrap_err()
      .to_string()
      .contains("requires one argument")
  );
  assert!(
    vm.eval(b"redis.setresp(4)", &abort.token())
      .unwrap_err()
      .to_string()
      .contains("RESP version must be 2 or 3.")
  );
}
