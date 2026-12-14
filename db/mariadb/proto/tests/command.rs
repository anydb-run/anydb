use anydb_mariadb_proto::{
  BinaryDate, BinaryDateTime, BinaryTime, BinaryValue, COM_RESET_CONNECTION, CURSOR_TYPE_READ_ONLY,
  Command, Error, FieldList, StmtExecute, StmtFetch, write_stmt_execute,
};

#[test]
fn text_command_round_trip() {
  let command_li = [
    Command::Quit,
    Command::Ping,
    Command::ResetConnection,
    Command::Query(b"select 1".as_slice()),
    Command::InitDb("app"),
    Command::StmtPrepare(b"select ?".as_slice()),
    Command::FieldList(FieldList {
      table: "user_table",
      wildcard: b"na%",
    }),
  ];
  for command in command_li {
    let mut wire = Vec::new();
    command.encode(&mut wire).expect("command encodes");
    assert_eq!(Command::decode(&wire, 0).expect("command decodes"), command);
  }
}

#[test]
fn statement_id_command_round_trip() {
  let command_li = [Command::StmtClose(0x0102_0304), Command::StmtReset(77)];
  for command in command_li {
    let mut wire = Vec::new();
    command.encode(&mut wire).expect("command encodes");
    assert_eq!(Command::decode(&wire, 0).expect("command decodes"), command);
  }
}

#[test]
fn stmt_fetch_round_trip() {
  let command = Command::StmtFetch(StmtFetch {
    stmt_id: 0x0a0b_0c0d,
    num_rows: 64,
  });
  let mut wire = Vec::new();
  command.encode(&mut wire).expect("command encodes");
  assert_eq!(wire[0], 0x1c);
  assert_eq!(&wire[1..5], &0x0a0b_0c0d_u32.to_le_bytes());
  assert_eq!(&wire[5..9], &64_u32.to_le_bytes());
  assert_eq!(Command::decode(&wire, 0).expect("command decodes"), command);

  let truncated = &wire[..8];
  assert!(matches!(
    Command::decode(truncated, 0),
    Err(Error::Eof { .. })
  ));
  let mut trailing = wire.clone();
  trailing.push(0);
  assert!(matches!(
    Command::decode(&trailing, 0),
    Err(Error::Trailing(1))
  ));
}

#[test]
fn stmt_execute_round_trips_null_bitmap_and_binary_value() {
  let value_li = [
    BinaryValue::Int(-9),
    BinaryValue::Uint(u64::MAX),
    BinaryValue::Float(1.5),
    BinaryValue::Double(-2.25),
    BinaryValue::Raw(b"payload"),
    BinaryValue::Date(BinaryDate {
      year: 2026,
      month: 12,
      day: 7,
    }),
    BinaryValue::DateTime(BinaryDateTime {
      year: 2026,
      month: 12,
      day: 7,
      hour: 8,
      minute: 9,
      second: 10,
      micro: 11,
    }),
    BinaryValue::Time(BinaryTime {
      negative: true,
      day: 2,
      hour: 3,
      minute: 4,
      second: 5,
      micro: 6,
    }),
    BinaryValue::Null,
    BinaryValue::Raw(b""),
  ];
  let mut wire = Vec::new();
  write_stmt_execute(&mut wire, 0x0a0b_0c0d, CURSOR_TYPE_READ_ONLY, 1, &value_li)
    .expect("execute encodes");

  let execute = match Command::decode(&wire, value_li.len() as u16).expect("command decodes") {
    Command::StmtExecute(execute) => execute,
    other => panic!("unexpected command {other:?}"),
  };
  assert_eq!(execute.stmt_id, 0x0a0b_0c0d);
  assert_eq!(execute.cursor_flag, CURSOR_TYPE_READ_ONLY);
  assert_eq!(execute.iteration_count, 1);
  assert!(execute.new_params_bound);
  assert_eq!(execute.null_bitmap.len(), 2);
  assert_eq!(execute.param_type.len(), value_li.len() * 2);

  let decoded_li: Vec<_> = execute
    .param_iter(execute.param_type)
    .expect("type list matches")
    .map(|value| value.expect("value decodes"))
    .collect();
  assert_eq!(decoded_li.as_slice(), value_li.as_slice());

  let mut reencoded = Vec::new();
  execute.encode(&mut reencoded).expect("body encodes");
  assert_eq!(reencoded, wire[1..]);
}

#[test]
fn stmt_execute_without_parameter_has_no_bitmap() {
  let mut wire = Vec::new();
  write_stmt_execute(&mut wire, 5, 0, 1, &[]).expect("execute encodes");
  let execute = match Command::decode(&wire, 0).expect("command decodes") {
    Command::StmtExecute(execute) => execute,
    other => panic!("unexpected command {other:?}"),
  };
  assert_eq!(
    execute,
    StmtExecute {
      stmt_id: 5,
      cursor_flag: 0,
      iteration_count: 1,
      param_count: 0,
      null_bitmap: &[],
      param_type: &[],
      new_params_bound: false,
      param_body: &[],
    }
  );
  assert_eq!(
    execute
      .param_iter(&[])
      .expect("empty type list matches")
      .count(),
    0
  );
}

#[test]
fn stmt_execute_rejects_a_short_type_list() {
  let value_li = [BinaryValue::Int(1), BinaryValue::Int(2)];
  let mut wire = Vec::new();
  write_stmt_execute(&mut wire, 1, 0, 1, &value_li).expect("execute encodes");
  let execute = match Command::decode(&wire, 2).expect("command decodes") {
    Command::StmtExecute(execute) => execute,
    other => panic!("unexpected command {other:?}"),
  };
  assert!(matches!(
    execute.param_iter(&execute.param_type[..2]),
    Err(Error::BadValue("prepared statement type list"))
  ));
}

#[test]
fn command_decoder_rejects_unknown_or_trailing_byte() {
  assert!(matches!(
    Command::decode(&[0x7f], 0),
    Err(Error::UnknownCommand(0x7f))
  ));
  assert!(matches!(Command::decode(&[], 0), Err(Error::Eof { .. })));
  assert!(matches!(
    Command::decode(&[0x0e, 0x00], 0),
    Err(Error::Trailing(1))
  ));
  assert!(matches!(
    Command::decode(&[0x1f, 0x01], 0),
    Err(Error::Trailing(1))
  ));
  let mut bad_reset = vec![COM_RESET_CONNECTION];
  bad_reset.push(1);
  assert!(matches!(
    Command::decode(&bad_reset, 0),
    Err(Error::Trailing(1))
  ));
}
