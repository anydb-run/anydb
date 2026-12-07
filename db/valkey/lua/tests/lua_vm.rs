use anydb_valkey_lua::{Error, Instr, LuaChunk, LuaProto, LuaTable, LuaValue, LuaVm};
use anydb_valkey_proto::RespFrame;
use hio_sync::AbortSource;

fn arithmetic_proto() -> LuaProto {
  LuaProto::new(
    vec![
      Instr::LoadInt(0, 2),
      Instr::LoadInt(1, 3),
      Instr::Add(2, 0, 1),
      Instr::Mul(2, 2, 0),
      Instr::Return(2),
    ],
    Vec::new(),
    4,
  )
}

#[test]
fn executes_arithmetic_bytecode() {
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = LuaVm::new();
  let result = vm.execute(&arithmetic_proto(), &abort).unwrap();
  assert_eq!(result, LuaValue::Number(10.0));
}

#[test]
fn out_of_range_jump_targets_are_rejected() {
  let source = AbortSource::new();
  let abort = source.token();
  let proto = LuaProto::new(vec![Instr::Jump(9)], Vec::new(), 1);
  let mut vm = LuaVm::new();
  assert!(matches!(
    vm.execute(&proto, &abort),
    Err(Error::Runtime("bytecode jump target is out of range"))
  ));
}

#[test]
fn instruction_budget_stops_runaway_chunk() {
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = LuaVm::with_budget(2);
  assert!(matches!(
    vm.execute(&arithmetic_proto(), &abort),
    Err(Error::BudgetExhausted)
  ));
}

#[test]
fn abort_token_cancels_execution() {
  let source = AbortSource::new();
  source.abort();
  let abort = source.token();
  let mut vm = LuaVm::new();
  assert!(matches!(
    vm.execute(&arithmetic_proto(), &abort),
    Err(Error::Base(_))
  ));
}

#[test]
fn globals_round_trip_through_the_vm() {
  let source = AbortSource::new();
  let abort = source.token();
  let proto = LuaProto::new(
    vec![
      Instr::GetGlobal(0, 0),
      Instr::SetGlobal(0, 0),
      Instr::Return(0),
    ],
    vec![LuaValue::Str(Box::from("counter"))],
    2,
  );
  let mut vm = LuaVm::new();
  vm.set_global("counter", LuaValue::Number(7.0));
  assert_eq!(vm.execute(&proto, &abort).unwrap(), LuaValue::Number(7.0));
  assert_eq!(vm.global().get("counter"), Some(&LuaValue::Number(7.0)));
}

#[test]
fn table_and_reply_projection() {
  let mut table = LuaTable::new();
  table.set("a", LuaValue::Number(1.0));
  table.set("b", LuaValue::Str(Box::from("two")));
  assert_eq!(table.len(), 2);
  assert!(table.get("missing").is_none());
  let value = LuaValue::Table(Box::new(table));
  let RespFrame::Array(Some(item_li)) = value.reply() else {
    panic!("table should project to an array");
  };
  assert_eq!(item_li.len(), 2);
  assert!(item_li.contains(&RespFrame::Integer(1)));
  assert!(item_li.contains(&RespFrame::Bulk(Some(b"two"))));
  assert_eq!(
    LuaValue::Str(Box::from("x")).reply(),
    RespFrame::Bulk(Some(b"x"))
  );
}

#[test]
fn chunk_owns_its_source_bytes() {
  let chunk = LuaChunk::new(b"return 1");
  assert_eq!(chunk.as_bytes(), b"return 1");
  assert_eq!(chunk.len(), 8);
  assert!(!chunk.is_empty());
}

#[test]
fn truthiness_matches_lua_rules() {
  assert!(!LuaValue::Nil.truthy());
  assert!(!LuaValue::Bool(false).truthy());
  assert!(LuaValue::Bool(true).truthy());
  assert!(LuaValue::Number(0.0).truthy());
  assert!(LuaValue::Str(Box::from("")).truthy());
}
