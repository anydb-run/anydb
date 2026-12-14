//! Commit-watermark and stale-pump guard regressions of the r4g1r card.
//!
//! A fake upstream master streams a small binlog script: one fully committed
//! transaction, then a second transaction whose `Xid` is held back, so a
//! `STOP SLAVE` lands inside an open transaction. The tests assert that the
//! durable slot position never passes a rolled-back transaction, that a
//! restart replays that transaction, that a stale pump cannot clobber the
//! fresh pump's slot state, and that unquoted dotted values still parse.

use core::{cell::RefCell, future::pending, time::Duration};
use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_engine_spi::RawConn;
use anydb_mariadb_proto::{
  AuthPlugin, BinlogEvent, COM_BINLOG_DUMP, COM_QUERY, COM_REGISTER_SLAVE, ChecksumAlg,
  ColumnDefinition41, ColumnMeta, EofPacket, EventBody, EventHeader, GtidEvent, HandshakeV10,
  MYSQL_TYPE_LONG, MYSQL_TYPE_VAR_STRING, OkPacket, PacketHeader, PacketSplitter, QueryEvent,
  RotateEvent, RowChange, RowImage, RowValue, RowsEvent, RowsKind, SERVER_CAPABILITY,
  SERVER_STATUS_AUTOCOMMIT, TableMapEvent, encode_text_row,
};
use anydb_net::{ListenerCfg, NetListener};
use hio::{
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  current_net_core, spawn_local,
  tcp::TcpStream,
  time::sleep,
};

use super::r4g1_repl::{cell, opt, slave_status, spawn_fixture, until};
use crate::support::{
  client::Client,
  snapshot::{DATABASE, Identity},
};

/// Upper bound for waiting until a pump acquires or releases its lease.
const LEASE_WINDOW: Duration = Duration::from_secs(3);
/// Upper bound covering one full renewal period of the subscription lease.
const RENEW_WINDOW: Duration = Duration::from_secs(8);
/// Wait that lets the stale pump reach its connect-timeout boundary (5 s).
const CONNECT_TIMEOUT_WAIT: Duration = Duration::from_secs(6);
/// Pause that lets streamed events reach the pump's open transaction.
const APPLY_PAUSE: Duration = Duration::from_millis(500);
/// Bytes of one socket read used to refill the fake master frame buffer.
const READ_CHUNK: usize = 8 * 1024;

/// Upstream server id reported by the fake master greeting and queries.
const MASTER_SERVER_ID: u32 = 7;
/// GTID domain of the fake master stream.
const DOMAIN_ID: u32 = 1;
/// Binlog position a subscriber resumes from without any scripted event.
const FIRST_POS: u32 = 4;
/// First scripted position, past the resume point like a real binlog head.
const SCRIPT_HEAD_POS: u32 = 44;
/// Position advance of one scripted event.
const POS_STRIDE: u32 = 50;
/// Table id shared by the fake table map and row events.
const TABLE_ID: u64 = 9;
/// Name of the replicated table created in the test database.
const REPL_TABLE: &str = "t";
/// Binlog file named by the scripted rotate event.
const ROTATE_FILE: &str = "bin.000002";
/// First-event offset inside [`ROTATE_FILE`].
const ROTATE_POS: u32 = 4;
/// Position of the transaction committed after the rotate.
const ROTATED_COMMIT_POS: u32 = 194;
/// Binlog file before the scripted rotate.
const FILE_ONE: &str = "bin.000001";

/// One binlog event staged for the fake master stream.
struct ScriptEvent {
  /// Binlog file this event belongs to.
  file: &'static str,
  /// Encoded event bytes, ready to frame.
  raw: Vec<u8>,
  /// `log_pos` header used by the resume filter.
  log_pos: u32,
  /// Sent on every dump connection regardless of the requested position.
  always: bool,
  /// Held back from the first dump connection.
  hold: bool,
}

/// Script plus position markers of the fake master stream.
struct MasterScript {
  /// Events in binlog order.
  event_li: Vec<ScriptEvent>,
  /// `log_pos` of the first transaction's committed `Xid`.
  committed_pos: u32,
  /// `log_pos` of the held-back second `Xid`.
  held_pos: u32,
}

/// Behaviour plan of the fake master.
struct MasterPlan {
  /// Hold the first connection without a greeting.
  stall_first: bool,
  /// Streamed binlog script.
  script: MasterScript,
  /// File name and offset requested by each dump connection.
  dump_li: RefCell<Vec<(String, u32)>>,
}

/// One bound fake master serving its accept loop on this core.
struct FakeMaster {
  /// Loopback address of the fake master listener.
  addr: SocketAddr,
  /// Shared behaviour plan.
  plan: Rc<MasterPlan>,
}

impl FakeMaster {
  /// Binds a fake master that streams the scripted transactions.
  fn spawn() -> Self {
    Self::build(false, master_script())
  }

  /// Binds a fake master whose first connection stalls without a greeting
  /// and whose served connections stream nothing.
  fn spawn_stall_first() -> Self {
    Self::build(
      true,
      MasterScript {
        event_li: Vec::new(),
        committed_pos: 0,
        held_pos: 0,
      },
    )
  }

  fn build(stall_first: bool, script: MasterScript) -> Self {
    let listener = NetListener::bind_tcp(
      current_net_core(),
      (Ipv4Addr::LOCALHOST, 0),
      ListenerCfg::default(),
    )
    .expect("fake master listener");
    let addr = listener.tcp_addr().expect("fake master address");
    let plan = Rc::new(MasterPlan {
      stall_first,
      script,
      dump_li: RefCell::new(Vec::new()),
    });
    let shared = Rc::clone(&plan);
    spawn_local(async move {
      let mut index = 0_usize;
      while let Ok(conn) = listener.accept_raw().await {
        let plan = Rc::clone(&shared);
        spawn_local(async move { serve_master(conn, index, plan).await });
        index += 1;
      }
    });
    Self { addr, plan }
  }
}

/// Serves one subscriber connection of the fake master.
async fn serve_master(conn: RawConn, index: usize, plan: Rc<MasterPlan>) {
  let RawConn::Tcp(stream, _) = conn else {
    return;
  };
  if index == 0 && plan.stall_first {
    // Hold the socket without a greeting so `BinlogClient::connect` stalls
    // until its renewal window elapses.
    hold_socket(stream).await;
    return;
  }
  let mut wire = FakeWire::new(stream);
  let script = &plan.script.event_li;
  let _ = run_master_session(&mut wire, index, script, &plan.dump_li).await;
}

/// Parks forever while keeping one socket alive.
async fn hold_socket(stream: TcpStream) {
  let _held = stream;
  pending::<()>().await;
}

/// Packet channel of one fake master connection.
struct FakeWire {
  io: TcpStream,
  buf: Vec<u8>,
}

impl FakeWire {
  fn new(io: TcpStream) -> Self {
    Self {
      io,
      buf: Vec::new(),
    }
  }

  /// Reads one physical packet with its sequence id.
  async fn read_packet(&mut self) -> io::Result<(u8, Vec<u8>)> {
    loop {
      if self.buf.len() >= 4 {
        let header = PacketHeader::decode(&self.buf)
          .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
        let end = header.frame_len();
        if self.buf.len() >= end {
          let payload = self.buf[4..end].to_vec();
          self.buf.drain(..end);
          return Ok((header.sequence_id, payload));
        }
      }
      let (res, chunk) = self.io.read(vec![0_u8; READ_CHUNK]).await;
      let cnt = res.map_err(io::Error::other)?;
      if cnt == 0 {
        return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
      }
      self.buf.extend_from_slice(&chunk[..cnt]);
    }
  }

  /// Writes one physical packet and flushes it.
  async fn write_packet(&mut self, payload: &[u8], seq: u8) -> io::Result<()> {
    let mut raw = Vec::with_capacity(payload.len() + 4);
    for frame in PacketSplitter::new(payload, seq) {
      frame.encode_into(&mut raw);
    }
    self.io.write_all(raw).await.0.map_err(io::Error::other)?;
    self.io.flush().await.map_err(io::Error::other)
  }
}

/// Runs the handshake, session queries and dump of one fake master session.
async fn run_master_session(
  wire: &mut FakeWire,
  index: usize,
  script: &[ScriptEvent],
  dump_li: &RefCell<Vec<(String, u32)>>,
) -> io::Result<()> {
  // Greeting; authentication is never verified by the fake master.
  let scramble = [0x42_u8; 32];
  let handshake = HandshakeV10::new(
    "11.4.5-MariaDB-fake",
    1,
    &scramble,
    "mysql_native_password",
    SERVER_CAPABILITY,
  );
  let mut greeting = Vec::new();
  handshake
    .encode(&mut greeting)
    .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
  wire.write_packet(&greeting, 0).await?;
  let _ = wire.read_packet().await?;
  reply_ok(wire, 2).await?;
  loop {
    let (seq, packet) = wire.read_packet().await?;
    match packet.first().copied() {
      Some(COM_QUERY) => {
        let sql = String::from_utf8_lossy(&packet[1..]).into_owned();
        if sql.contains("SELECT") {
          result_set(wire, seq, select_value(&sql)).await?;
        } else {
          reply_ok(wire, seq.wrapping_add(1)).await?;
        }
      }
      Some(COM_REGISTER_SLAVE) => reply_ok(wire, seq.wrapping_add(1)).await?,
      Some(COM_BINLOG_DUMP) => {
        let raw = packet.get(1..5).unwrap_or(&[0, 0, 0, 0]);
        let requested_pos = u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]);
        let requested_file =
          String::from_utf8_lossy(packet.get(11..).unwrap_or_default()).into_owned();
        dump_li
          .borrow_mut()
          .push((requested_file.clone(), requested_pos));
        stream_script(
          wire,
          seq.wrapping_add(1),
          script,
          &requested_file,
          requested_pos,
          index,
        )
        .await?;
        // Keep the dump open like a real master: the socket stays live with a
        // read in flight, and any subscriber traffic ends the session.
        loop {
          let (res, _chunk) = wire.io.read(vec![0_u8; READ_CHUNK]).await;
          if res.map(|cnt| cnt == 0).unwrap_or(true) {
            return Ok(());
          }
        }
      }
      _ => return Ok(()),
    }
  }
}

/// Session variable value reported for one setup query.
fn select_value(sql: &str) -> &'static str {
  if sql.contains("COLLATION_SERVER") {
    "utf8mb4_general_ci"
  } else if sql.contains("TIME_ZONE") {
    "UTC"
  } else if sql.contains("binlog_storage_engine") {
    "InnoDB"
  } else if sql.contains("gtid_domain_id") {
    "1"
  } else if sql.contains("server_id") {
    "7"
  } else {
    "OFF"
  }
}

/// Replies one plain OK packet.
async fn reply_ok(wire: &mut FakeWire, seq: u8) -> io::Result<()> {
  let mut body = Vec::new();
  OkPacket::new(0, 0, SERVER_STATUS_AUTOCOMMIT).encode(&mut body);
  wire.write_packet(&body, seq).await
}

/// Replies a one-column result set carrying `value`.
async fn result_set(wire: &mut FakeWire, seq: u8, value: &str) -> io::Result<()> {
  let mut seq = seq.wrapping_add(1);
  wire.write_packet(&[1], seq).await?;
  seq = seq.wrapping_add(1);
  let column = ColumnDefinition41 {
    catalog: b"def",
    schema: b"",
    table: b"",
    org_table: b"",
    name: b"V",
    org_name: b"V",
    character_set: 33,
    column_length: 64,
    column_type: 253,
    flag: 0,
    decimal: 0,
  };
  let mut column_body = Vec::new();
  column
    .encode(&mut column_body)
    .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err))?;
  wire.write_packet(&column_body, seq).await?;
  seq = seq.wrapping_add(1);
  let mut eof = Vec::new();
  EofPacket::new(0, 2).encode(&mut eof);
  wire.write_packet(&eof, seq).await?;
  seq = seq.wrapping_add(1);
  let mut row = Vec::new();
  encode_text_row(&[Some(value.as_bytes())], &mut row);
  wire.write_packet(&row, seq).await?;
  wire.write_packet(&eof, seq.wrapping_add(1)).await
}

/// Frames the scripted events the requested position has not covered yet.
async fn stream_script(
  wire: &mut FakeWire,
  mut seq: u8,
  script: &[ScriptEvent],
  requested_file: &str,
  requested_pos: u32,
  index: usize,
) -> io::Result<()> {
  let mut streaming = false;
  for event in script {
    if !streaming {
      if event.always {
        wire.write_packet(&event.raw, seq).await?;
        seq = seq.wrapping_add(1);
        continue;
      }
      if event.file != requested_file || event.log_pos <= requested_pos {
        continue;
      }
      streaming = true;
    }
    // A real master keeps streaming across a rotate; the file name only
    // selects where a fresh dump starts.
    if event.hold && index == 0 {
      continue;
    }
    wire.write_packet(&event.raw, seq).await?;
    seq = seq.wrapping_add(1);
  }
  Ok(())
}

/// Builds the scripted stream: one committed transaction plus one open one.
fn master_script() -> MasterScript {
  let mut pos = SCRIPT_HEAD_POS;
  let mut event_li = Vec::new();
  // The table map rides every dump connection: a resumed decoder holds no
  // schema state of its own.
  let map_header = event_header(0);
  let map_event = BinlogEvent::new(map_header, table_map_body());
  let map_raw = map_event
    .encode(ChecksumAlg::Off)
    .expect("table map encode");
  event_li.push(ScriptEvent {
    file: FILE_ONE,
    raw: map_raw,
    log_pos: 0,
    always: true,
    hold: false,
  });
  // First transaction: applied and committed on the replica.
  push_event(&mut event_li, &mut pos, gtid_event(1), false, false);
  push_event(&mut event_li, &mut pos, begin_event(), false, false);
  push_event(
    &mut event_li,
    &mut pos,
    write_rows_event(1, "one"),
    false,
    false,
  );
  push_event(&mut event_li, &mut pos, xid_event(), false, false);
  let committed_pos = pos - POS_STRIDE;
  // Second transaction: streamed to the replica but its commit stays held,
  // so a `STOP SLAVE` lands inside the open transaction.
  push_event(&mut event_li, &mut pos, gtid_event(2), false, false);
  push_event(&mut event_li, &mut pos, begin_event(), false, false);
  push_event(
    &mut event_li,
    &mut pos,
    write_rows_event(2, "two"),
    false,
    false,
  );
  push_event(&mut event_li, &mut pos, xid_event(), false, true);
  let held_pos = pos - POS_STRIDE;
  MasterScript {
    event_li,
    committed_pos,
    held_pos,
  }
}

/// Builds a script whose committed transaction is followed by a rotate into
/// a new binlog file, where a second transaction commits.
fn rotate_script() -> MasterScript {
  let mut pos = SCRIPT_HEAD_POS;
  let mut event_li = Vec::new();
  let map_event = BinlogEvent::new(event_header(0), table_map_body());
  event_li.push(ScriptEvent {
    file: FILE_ONE,
    raw: map_event
      .encode(ChecksumAlg::Off)
      .expect("table map encode"),
    log_pos: 0,
    always: true,
    hold: false,
  });
  push_event(&mut event_li, &mut pos, gtid_event(1), false, false);
  push_event(&mut event_li, &mut pos, begin_event(), false, false);
  push_event(
    &mut event_li,
    &mut pos,
    write_rows_event(1, "one"),
    false,
    false,
  );
  push_event(&mut event_li, &mut pos, xid_event(), false, false);
  let committed_pos = pos - POS_STRIDE;
  push_event(
    &mut event_li,
    &mut pos,
    EventBody::Rotate(RotateEvent {
      position: u64::from(ROTATE_POS),
      new_log_name: ROTATE_FILE.to_owned(),
    }),
    false,
    false,
  );
  // The new file restarts at ROTATE_POS; its first event ends at the usual
  // script head. Its commit stays held on the first dump connection so
  // `STOP SLAVE` lands between the rotate and the commit.
  pos = SCRIPT_HEAD_POS;
  push_event_in(
    &mut event_li,
    &mut pos,
    ROTATE_FILE,
    gtid_event(2),
    false,
    false,
  );
  push_event_in(
    &mut event_li,
    &mut pos,
    ROTATE_FILE,
    begin_event(),
    false,
    false,
  );
  push_event_in(
    &mut event_li,
    &mut pos,
    ROTATE_FILE,
    write_rows_event(2, "two"),
    false,
    false,
  );
  push_event_in(
    &mut event_li,
    &mut pos,
    ROTATE_FILE,
    xid_event(),
    false,
    true,
  );
  MasterScript {
    event_li,
    committed_pos,
    held_pos: 0,
  }
}

/// Encodes one event of the first binlog file at `pos`.
fn push_event(
  event_li: &mut Vec<ScriptEvent>,
  pos: &mut u32,
  body: EventBody,
  always: bool,
  hold: bool,
) {
  push_event_in(event_li, pos, FILE_ONE, body, always, hold);
}

/// Encodes one event of `file` at `pos` and advances the position stride.
fn push_event_in(
  event_li: &mut Vec<ScriptEvent>,
  pos: &mut u32,
  file: &'static str,
  body: EventBody,
  always: bool,
  hold: bool,
) {
  let event = BinlogEvent::new(event_header(*pos), body);
  let raw = event.encode(ChecksumAlg::Off).expect("event encode");
  event_li.push(ScriptEvent {
    file,
    raw,
    log_pos: *pos,
    always,
    hold,
  });
  *pos += POS_STRIDE;
}

/// Common header of one fake event at `log_pos`.
fn event_header(log_pos: u32) -> EventHeader {
  EventHeader {
    timestamp: 0,
    type_code: 0,
    server_id: MASTER_SERVER_ID,
    event_size: 0,
    log_pos,
    flags: 0,
  }
}

/// GTID marker of one fake transaction.
fn gtid_event(seq_no: u64) -> EventBody {
  EventBody::Gtid(GtidEvent {
    seq_no,
    domain_id: DOMAIN_ID,
    flags: 0,
    reserved: [0; 6],
  })
}

/// Statement head of every fake transaction.
fn begin_event() -> EventBody {
  EventBody::Query(QueryEvent {
    thread_id: 0,
    exec_time: 0,
    db_name: String::new(),
    error_code: 0,
    status_var_li: Vec::new(),
    sql: String::from("BEGIN"),
  })
}

/// One row-based insert of `(id, v)` into the replicated table.
fn write_rows_event(id: i32, v: &str) -> EventBody {
  let mut text = Vec::with_capacity(v.len() + 1);
  text.push(u8::try_from(v.len()).expect("short text"));
  text.extend_from_slice(v.as_bytes());
  EventBody::Rows(RowsEvent {
    kind: RowsKind::Write,
    table_id: TABLE_ID,
    flags: 0,
    column_count: 2,
    present_li: vec![0b11],
    present2_li: None,
    change_li: vec![RowChange {
      before: None,
      after: RowImage {
        value_li: vec![
          RowValue::Bytes(id.to_le_bytes().to_vec()),
          RowValue::Bytes(text),
        ],
      },
    }],
  })
}

/// Commit marker of one fake transaction.
fn xid_event() -> EventBody {
  EventBody::Xid(1)
}

/// Table map of the replicated two-column table.
fn table_map_body() -> EventBody {
  EventBody::TableMap(TableMapEvent {
    table_id: TABLE_ID,
    flags: 0,
    db_name: String::from(DATABASE),
    table_name: String::from(REPL_TABLE),
    column_type_li: vec![MYSQL_TYPE_LONG, MYSQL_TYPE_VAR_STRING],
    metadata: 20_u16.to_le_bytes().to_vec(),
    meta_li: vec![
      ColumnMeta::default(),
      ColumnMeta {
        max_len: 20,
        bit_bytes: 0,
      },
    ],
    null_bitmap: vec![0],
    optional_metadata: Vec::new(),
  })
}

/// Gtid text rendered by `SHOW SLAVE STATUS` for one committed transaction.
fn gtid_text(seq_no: u64) -> String {
  format!("{DOMAIN_ID}-{MASTER_SERVER_ID}-{seq_no}")
}

#[hio::test]
async fn mid_txn_stop_keeps_the_committed_watermark_and_replays() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let master = FakeMaster::spawn();
  let fixture = spawn_fixture(&identity).await;
  let (tenant_id, db_id) = fixture.slot_owner().await;
  let mut client = Client::dial(fixture.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");
  // Row assertions run on a second session: a data statement binds its
  // session to the catalog database id, and the replication keys must stay
  // the ones this control session was created with.
  let mut reader = Client::dial(fixture.addr).await.expect("dial");
  reader.login(&identity, &opt()).await.expect("login");

  assert_eq!(
    client
      .query("CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(20))")
      .await
      .expect("create")[0][0],
    0x00
  );
  let change = format!(
    "CHANGE MASTER TO MASTER_HOST='127.0.0.1', MASTER_PORT={}, MASTER_USER='repl', \
     MASTER_PASSWORD='pw', MASTER_LOG_FILE='bin.000001', MASTER_LOG_POS={FIRST_POS}",
    master.addr.port()
  );
  assert_eq!(client.query(&change).await.expect("change")[0][0], 0x00);
  assert_eq!(
    client.query("START SLAVE").await.expect("start")[0][0],
    0x00
  );

  assert!(
    until(
      || fixture.slot_pos(tenant_id, db_id) == Some(master.plan.script.committed_pos),
      LEASE_WINDOW,
    )
    .await,
    "the first transaction must commit and persist its position"
  );
  // Give the second, still-open transaction time to be applied in-txn before
  // the STOP lands inside it. Every assertion below holds regardless of how
  // many events the pump managed to read.
  sleep(APPLY_PAUSE).await;
  assert_eq!(client.query("STOP SLAVE").await.expect("stop")[0][0], 0x00);
  assert!(
    until(
      || fixture.lease_row(tenant_id, db_id).is_none(),
      RENEW_WINDOW,
    )
    .await,
    "STOP SLAVE must release the subscription lease"
  );
  assert_eq!(
    fixture.slot_pos(tenant_id, db_id),
    Some(master.plan.script.committed_pos),
    "the durable position must stay at the committed Xid, never past the open transaction"
  );
  let status = slave_status(&mut client).await;
  assert_eq!(
    cell(&status, "Read_Master_Log_Pos"),
    master.plan.script.committed_pos.to_string()
  );
  assert_eq!(
    cell(&status, "Gtid_Slave_Pos"),
    gtid_text(1),
    "the open transaction's GTID must not join the durable position"
  );
  assert_eq!(cell(&status, "Slave_IO_Running"), "No");
  let row_li = reader
    .query_row("SELECT id FROM t ORDER BY id")
    .await
    .expect("select");
  assert_eq!(
    row_li.len(),
    1,
    "the open transaction must not surface before the replay, got {row_li:?}"
  );

  assert_eq!(
    client.query("START SLAVE").await.expect("restart")[0][0],
    0x00
  );
  assert!(
    until(
      || fixture.slot_pos(tenant_id, db_id) == Some(master.plan.script.held_pos),
      RENEW_WINDOW,
    )
    .await,
    "the restart must replay the rolled-back transaction and commit it"
  );
  let row_li = reader
    .query_row("SELECT id FROM t ORDER BY id")
    .await
    .expect("select");
  assert_eq!(
    row_li.len(),
    2,
    "the replayed transaction must be restored after the restart, got {row_li:?}"
  );
  assert_eq!(
    cell(&slave_status(&mut client).await, "Gtid_Slave_Pos"),
    gtid_text(2)
  );
  assert_eq!(client.query("STOP SLAVE").await.expect("stop")[0][0], 0x00);
  client.quit().await.expect("quit");
}

#[hio::test]
async fn rotate_persists_the_new_file_and_offset_across_restart() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let master = FakeMaster::build(false, rotate_script());
  let fixture = spawn_fixture(&identity).await;
  let (tenant_id, db_id) = fixture.slot_owner().await;
  let mut client = Client::dial(fixture.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  assert_eq!(
    client
      .query("CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(20))")
      .await
      .expect("create")[0][0],
    0x00
  );
  let change = format!(
    "CHANGE MASTER TO MASTER_HOST='127.0.0.1', MASTER_PORT={}, MASTER_USER='repl', \
     MASTER_PASSWORD='pw', MASTER_LOG_FILE='{FILE_ONE}', MASTER_LOG_POS={FIRST_POS}",
    master.addr.port()
  );
  assert_eq!(client.query(&change).await.expect("change")[0][0], 0x00);
  assert_eq!(
    client.query("START SLAVE").await.expect("start")[0][0],
    0x00
  );
  // The rotate switches file and offset before the second transaction commits.
  // Its `Xid` is held on the first connection, so the durable position stays
  // at the rotated first-event offset.
  assert!(
    until(
      || fixture.slot_file(tenant_id, db_id).as_deref() == Some(ROTATE_FILE),
      LEASE_WINDOW,
    )
    .await,
    "the rotate event must persist the new file at its first-event offset"
  );
  assert_eq!(client.query("STOP SLAVE").await.expect("stop")[0][0], 0x00);
  assert!(
    until(
      || fixture.lease_row(tenant_id, db_id).is_none(),
      RENEW_WINDOW,
    )
    .await,
    "STOP SLAVE must release the subscription lease"
  );

  let status = slave_status(&mut client).await;
  assert_eq!(cell(&status, "Master_Log_File"), ROTATE_FILE);
  assert_eq!(cell(&status, "Read_Master_Log_Pos"), ROTATE_POS.to_string());

  // The restart must ask the master for the rotated file at offset 4. Asking
  // for the old file at the old offset would replay the first transaction and
  // never reach the one that follows the rotate.
  assert_eq!(
    client.query("START SLAVE").await.expect("restart")[0][0],
    0x00
  );
  assert!(
    until(|| master.plan.dump_li.borrow().len() >= 2, RENEW_WINDOW).await,
    "the restart must open a second binlog dump"
  );
  assert_eq!(
    master.plan.dump_li.borrow().last(),
    Some(&(ROTATE_FILE.to_owned(), ROTATE_POS)),
    "the restart must request the rotated file at its first-event offset"
  );
  assert!(
    until(
      || fixture.slot_pos(tenant_id, db_id) == Some(ROTATED_COMMIT_POS),
      RENEW_WINDOW,
    )
    .await,
    "the resumed stream must apply and commit the transaction in the new file"
  );
  assert_eq!(client.query("STOP SLAVE").await.expect("stop")[0][0], 0x00);
  let status = slave_status(&mut client).await;
  assert_eq!(cell(&status, "Master_Log_File"), ROTATE_FILE);
  assert_eq!(
    cell(&status, "Read_Master_Log_Pos"),
    ROTATED_COMMIT_POS.to_string()
  );
  assert_eq!(cell(&status, "Gtid_Slave_Pos"), gtid_text(2));
  client.quit().await.expect("quit");
}

#[hio::test]
async fn stale_pump_exit_cannot_clobber_the_fresh_pump() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let master = FakeMaster::spawn_stall_first();
  let fixture = spawn_fixture(&identity).await;
  let (tenant_id, db_id) = fixture.slot_owner().await;
  let mut client = Client::dial(fixture.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  let change = format!(
    "CHANGE MASTER TO MASTER_HOST='127.0.0.1', MASTER_PORT={}, MASTER_USER='repl', \
     MASTER_PASSWORD='pw'",
    master.addr.port()
  );
  assert_eq!(client.query(&change).await.expect("change")[0][0], 0x00);
  // Pump A acquires the lease and then stalls inside the connect window.
  assert_eq!(
    client.query("START SLAVE").await.expect("start")[0][0],
    0x00
  );
  assert!(
    until(
      || fixture.lease_row(tenant_id, db_id).is_some(),
      LEASE_WINDOW,
    )
    .await,
    "the first pump must hold the subscription lease while connecting"
  );
  // Swap pumps while A still hangs in its connect window.
  assert_eq!(client.query("STOP SLAVE").await.expect("stop")[0][0], 0x00);
  assert_eq!(
    client.query("START SLAVE").await.expect("restart")[0][0],
    0x00
  );
  assert!(
    until(
      || fixture.lease_row(tenant_id, db_id).is_some(),
      LEASE_WINDOW,
    )
    .await,
    "the fresh pump must acquire the subscription lease"
  );

  // A wakes past its connect timeout and must skip the terminal write: the
  // lease now belongs to the fresh pump, and clearing the run flag here
  // would kill it at its next renewal boundary.
  sleep(CONNECT_TIMEOUT_WAIT).await;
  let status = slave_status(&mut client).await;
  assert_eq!(
    cell(&status, "Slave_IO_Running"),
    "Yes",
    "the fresh pump must keep the slot running after the stale pump exits, got {status:?}"
  );
  assert_eq!(
    cell(&status, "Last_Error"),
    "",
    "the stale pump must not record its failure into the fresh pump's slot"
  );
  assert_eq!(client.query("STOP SLAVE").await.expect("stop")[0][0], 0x00);
  client.quit().await.expect("quit");
}

#[hio::test]
async fn change_master_accepts_unquoted_dotted_values() {
  let identity = Identity::new(AuthPlugin::MysqlNativePassword);
  let fixture = spawn_fixture(&identity).await;
  let mut client = Client::dial(fixture.addr).await.expect("dial");
  client.login(&identity, &opt()).await.expect("login");

  let change = "CHANGE MASTER TO MASTER_HOST=master.example.com, MASTER_PORT=3306, \
                MASTER_USER=repl, MASTER_PASSWORD=pw, \
                MASTER_LOG_FILE=bin.000001, MASTER_LOG_POS=4, MASTER_CONNECT_RETRY=7";
  assert_eq!(
    client.query(change).await.expect("change")[0][0],
    0x00,
    "unquoted dotted values must parse as one token each"
  );
  let status = slave_status(&mut client).await;
  assert_eq!(cell(&status, "Master_Host"), "master.example.com");
  assert_eq!(cell(&status, "Master_User"), "repl");
  assert_eq!(cell(&status, "Master_Port"), "3306");
  assert_eq!(cell(&status, "Connect_Retry"), "7");
  assert_eq!(cell(&status, "Master_Log_File"), "bin.000001");
  assert_eq!(cell(&status, "Read_Master_Log_Pos"), "4");

  // A dotted host update replaces only its own option and keeps the rest.
  assert_eq!(
    client
      .query("CHANGE MASTER TO MASTER_HOST=192.168.1.11")
      .await
      .expect("change")[0][0],
    0x00
  );
  let status = slave_status(&mut client).await;
  assert_eq!(cell(&status, "Master_Host"), "192.168.1.11");
  assert_eq!(cell(&status, "Master_Log_File"), "bin.000001");
  assert_eq!(cell(&status, "Read_Master_Log_Pos"), "4");
  client.quit().await.expect("quit");
}
