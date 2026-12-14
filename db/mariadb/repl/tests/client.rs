//! Subscriber setup order, master values and failure mapping.

use std::{
  cell::RefCell,
  collections::VecDeque,
  future::Future,
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
};

use anydb_mariadb_proto::{
  AUTH_MYSQL_NATIVE_PASSWORD, ChecksumAlg, Command, EofPacket, ErrPacket, HandshakeV10, OkPacket,
  SERVER_CAPABILITY, encode_text_row, text_column,
};
use anydb_mariadb_repl::{
  Error, Gtid, MASTER_INFO_QUERY_LI, MasterInfo, ReplCfg, ReplPacketIo, Result, SET_CHECKSUM_SQL,
  setup,
};

fn ready<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  match fut.as_mut().poll(&mut cx) {
    Poll::Ready(out) => out,
    Poll::Pending => panic!("future must complete without an executor"),
  }
}

type WriteLog = Rc<RefCell<Vec<Vec<u8>>>>;

struct MockIo {
  reply_li: VecDeque<Vec<u8>>,
  write_li: WriteLog,
}

impl MockIo {
  fn new(reply_li: Vec<Vec<u8>>) -> (Self, WriteLog) {
    let write_li = Rc::new(RefCell::new(Vec::new()));
    (
      Self {
        reply_li: reply_li.into(),
        write_li: Rc::clone(&write_li),
      },
      write_li,
    )
  }
}

impl ReplPacketIo for MockIo {
  async fn read_packet(&mut self) -> Result<Vec<u8>> {
    self
      .reply_li
      .pop_front()
      .ok_or_else(|| Error::Protocol("mock ran out of replies".to_owned()))
  }

  async fn write_packet(&mut self, payload: &[u8]) -> Result<()> {
    self.write_li.borrow_mut().push(payload.to_vec());
    Ok(())
  }

  fn begin_command(&mut self) {}
}

fn handshake() -> Vec<u8> {
  let mut out = Vec::new();
  HandshakeV10::new(
    "13.2.1-MariaDB",
    1,
    b"12345678901234567890",
    AUTH_MYSQL_NATIVE_PASSWORD,
    SERVER_CAPABILITY,
  )
  .encode(&mut out)
  .expect("handshake");
  out
}

fn ok() -> Vec<u8> {
  let mut out = Vec::new();
  OkPacket::new(0, 0, 0).encode(&mut out);
  out
}

fn err(code: u16, message: &str) -> Vec<u8> {
  let mut out = Vec::new();
  ErrPacket::new(code, b"HY000", message.as_bytes())
    .encode(&mut out)
    .expect("err packet");
  out
}

fn result_set(value: &[u8]) -> Vec<Vec<u8>> {
  let count = vec![1];
  let mut column = Vec::new();
  text_column(b"v", b"", b"")
    .encode(&mut column)
    .expect("column");
  let mut eof = Vec::new();
  EofPacket::new(0, 0).encode(&mut eof);
  let mut row = Vec::new();
  encode_text_row(&[Some(value)], &mut row);
  vec![count, column, eof.clone(), row, eof]
}

fn ok_sequence(values: &[&[u8]]) -> Vec<Vec<u8>> {
  // Handshake, authentication OK, checksum statement OK, then the queries.
  let mut out = vec![handshake(), ok(), ok()];
  for value in values {
    out.extend(result_set(value));
  }
  // `SET @slave_connect_state` and the replica registration acknowledgements.
  out.push(ok());
  out.push(ok());
  out
}

#[test]
fn setup_runs_the_upstream_session_order() {
  let replies = ok_sequence(&[
    b"utf8mb4_general_ci",
    b"SYSTEM",
    b"InnoDB",
    b"0",
    b"1",
    b"CRC32",
  ]);
  let (mut io, writes) = MockIo::new(replies);
  let cfg = ReplCfg::new("master", 3306, "repl", "secret", 7).with_checkpoint(Gtid {
    domain: 0,
    server_id: 1,
    seq: 5,
  });
  let master = ready(setup(&mut io, &cfg)).expect("setup");
  assert_eq!(
    master,
    MasterInfo {
      server_id: 1,
      gtid_domain_id: 0,
      checksum: ChecksumAlg::Crc32,
      collation_server: "utf8mb4_general_ci".to_owned(),
      time_zone: "SYSTEM".to_owned(),
      binlog_storage_engine: "InnoDB".to_owned(),
      checkpoint: Some(Gtid {
        domain: 0,
        server_id: 1,
        seq: 5,
      }),
    }
  );

  let writes = writes.borrow();
  assert_eq!(writes.len(), 1 + 1 + MASTER_INFO_QUERY_LI.len() + 1 + 1 + 1);
  assert_eq!(
    Command::decode(&writes[1], 0).expect("checksum statement"),
    Command::Query(SET_CHECKSUM_SQL.as_bytes())
  );
  for (index, sql) in MASTER_INFO_QUERY_LI.iter().enumerate() {
    assert_eq!(
      Command::decode(&writes[2 + index], 0).expect("master query"),
      Command::Query(sql.as_bytes())
    );
  }
  let gtid_set = Command::decode(&writes[2 + MASTER_INFO_QUERY_LI.len()], 0).expect("gtid state");
  match gtid_set {
    Command::Query(sql) => assert_eq!(sql, b"SET @slave_connect_state='0-1-5'"),
    other => panic!("unexpected command: {other:?}"),
  }
  let register_index = 3 + MASTER_INFO_QUERY_LI.len();
  assert!(matches!(
    Command::decode(&writes[register_index], 0).expect("register"),
    Command::RegisterSlave(_)
  ));
  assert!(matches!(
    Command::decode(&writes[register_index + 1], 0).expect("dump"),
    Command::BinlogDump(_)
  ));
}

#[test]
fn a_rejected_master_query_is_a_fatal_binlog_error() {
  let mut replies = vec![handshake(), ok(), err(1142, "SELECT command denied")];
  replies.extend(ok_sequence(&[b"utf8mb4_general_ci"]));
  let (mut io, _writes) = MockIo::new(replies);
  let cfg = ReplCfg::new("master", 3306, "repl", "secret", 7);
  let error = ready(setup(&mut io, &cfg)).expect_err("setup must fail");
  assert!(matches!(error, Error::MasterFatal(_)), "{error:?}");
}

#[test]
fn unknown_authentication_plugin_is_rejected() {
  let mut out = Vec::new();
  HandshakeV10::new(
    "13.2.1-MariaDB",
    1,
    b"12345678901234567890",
    "client_unix_socket",
    SERVER_CAPABILITY,
  )
  .encode(&mut out)
  .expect("handshake");
  let (mut io, _writes) = MockIo::new(vec![out]);
  let cfg = ReplCfg::new("master", 3306, "repl", "secret", 7);
  let error = ready(setup(&mut io, &cfg)).expect_err("setup must fail");
  assert!(matches!(error, Error::MasterFatal(_)), "{error:?}");
}

#[test]
fn malformed_err_packet_is_not_silently_accepted() {
  let (mut io, _writes) = MockIo::new(vec![b"\xff".to_vec()]);
  let cfg = ReplCfg::new("master", 3306, "repl", "secret", 7);
  let error = ready(setup(&mut io, &cfg)).expect_err("setup must fail");
  assert!(matches!(error, Error::MasterFatal(_)), "{error:?}");
}
