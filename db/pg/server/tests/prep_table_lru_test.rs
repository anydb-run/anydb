//! Integration tests for `PrepTable` O(1) LRU eviction, `PREP_BYTE_CAP` enforcement,
//! and fail-closed `54000` rejection of single oversized `Parse` frames.

use std::{
  borrow::Cow,
  cell::RefCell,
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_base::{Oid, PgDiag, TimeoutBudget, TimeoutCfg};
use anydb_pg_net::{NetCfg, StreamCfg};
use anydb_pg_proto::{
  BeMessage, BindMessage, BindReq, BindValueList, CopyOutStep, ErrorResponse, ExecOutput,
  ExecuteMessage, FeMessage, FieldDescription, GucDelta, NotificationItem, PROTOCOL_VERSION_3,
  ParseMessage, PgResult, ReplFrame, ReplHandlerSpi, ReplOutcome, ReplStreamSpi, SqlSessionSpi,
  StmtDescription, TransactionStatus, recycle_bind_value_list,
};
use anydb_pg_server::{ActiveSession, Incoming, Listener, PrepEntry, PrepTable, prep_upsert};
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::{DatabaseId, EngineId, PrincipalId, TenantId};
use hio::{current_net_core, spawn_local, tcp::TcpStream};
use hio_buf::{ReadRentExt, WriteRentExt};
use hio_conn::TlsMode;
use hio_sync::AbortToken;
use hipstr::LocalHipStr;
use ihash::HashSet;

fn test_identity() -> SessionIdentity {
  SessionIdentity {
    engine_id: EngineId::PG,
    tenant_id: TenantId::new(7).expect("tenant"),
    tenant_name: "acme".into(),
    db_id: DatabaseId::new(9),
    db_name: "appdb".into(),
    principal_id: PrincipalId::new(3).expect("principal"),
    principal_name: "alice".into(),
    is_superuser: false,
    is_system: false,
    can_replicate: false,
    require_tls: false,
    timeout_ceiling_ms: u64::MAX,
  }
}

struct NoopRepl;
struct NoopStream;

impl ReplStreamSpi for NoopStream {
  async fn next_frame<'s>(&'s mut self, _: &AbortToken) -> PgResult<Option<ReplFrame<'s>>> {
    Ok(None)
  }
  async fn on_standby_status(&mut self, _: &[u8], _: &AbortToken) -> PgResult<()> {
    Ok(())
  }
  async fn finish(&mut self, _: &AbortToken) -> PgResult<()> {
    Ok(())
  }
}

impl ReplHandlerSpi for NoopRepl {
  type Stream = NoopStream;
  async fn cleanup(&mut self) {}
  async fn handle_command<'s>(
    &'s mut self,
    _: &SessionIdentity,
    _: &str,
    _: TimeoutBudget,
    _: &AbortToken,
  ) -> PgResult<ReplOutcome<'s, Self::Stream>> {
    Ok(ReplOutcome::Done { tag: "OK" })
  }
}

#[derive(Default)]
struct Trace {
  parsed: HashSet<String>,
  closed: Vec<String>,
  bound_stmts: Vec<String>,
}

struct MockPrepSession {
  trace: Rc<RefCell<Trace>>,
}

impl SqlSessionSpi for MockPrepSession {
  fn txn_status(&self) -> TransactionStatus {
    TransactionStatus::Idle
  }
  fn can_dehydrate(&self) -> bool {
    true
  }
  fn is_terminated(&self) -> bool {
    false
  }
  async fn begin_simple_batch(&mut self, _: TimeoutBudget, _: &AbortToken) -> PgResult<()> {
    Ok(())
  }
  async fn end_simple_batch(&mut self, _: bool) -> PgResult<()> {
    Ok(())
  }
  async fn sync(&mut self, _: bool) -> PgResult<()> {
    Ok(())
  }
  async fn execute_simple<'s>(
    &'s mut self,
    _: &str,
    _: TimeoutBudget,
    _: &AbortToken,
  ) -> PgResult<Vec<ExecOutput<'s>>> {
    Ok(Vec::new())
  }
  async fn parse(
    &mut self,
    name: &str,
    sql: &str,
    _: &[Oid],
    _: TimeoutBudget,
    _: &AbortToken,
  ) -> PgResult<()> {
    if sql == "BAD SQL" {
      return Err(Box::new(PgDiag::new("42601", "syntax error at BAD SQL")));
    }
    self.trace.borrow_mut().parsed.insert(name.to_owned());
    Ok(())
  }
  async fn bind(&mut self, req: BindReq<'_>) -> PgResult<()> {
    let mut trace = self.trace.borrow_mut();
    if !trace.parsed.contains(req.stmt) {
      return Err(Box::new(PgDiag::new(
        "26000",
        "prepared statement does not exist",
      )));
    }
    trace.bound_stmts.push(req.stmt.to_owned());
    Ok(())
  }
  async fn describe_stmt<'s>(&'s self, _: &str) -> PgResult<StmtDescription<'s>> {
    Ok(StmtDescription {
      param_oid_li: Vec::new(),
      field_li: Vec::new(),
    })
  }
  async fn describe_portal<'s>(&'s self, _: &str) -> PgResult<Vec<FieldDescription<'s>>> {
    Ok(Vec::new())
  }
  async fn execute_portal<'s>(
    &'s mut self,
    _: &str,
    _: u32,
    _: TimeoutBudget,
    _: &AbortToken,
  ) -> PgResult<ExecOutput<'s>> {
    Ok(ExecOutput::Command {
      cmd_tag: Cow::Borrowed("SELECT 1"),
    })
  }
  async fn close_stmt(&mut self, stmt: &str) -> PgResult<()> {
    let mut trace = self.trace.borrow_mut();
    trace.parsed.remove(stmt);
    trace.closed.push(stmt.to_owned());
    Ok(())
  }
  async fn close_portal(&mut self, _: &str) -> PgResult<()> {
    Ok(())
  }
  async fn set_guc(&mut self, _: &str, _: &str) -> PgResult<()> {
    Ok(())
  }
  fn get_guc(&self, _: &str) -> Option<Cow<'_, str>> {
    None
  }
  fn timeout_cfg(&self) -> TimeoutCfg {
    TimeoutCfg::default()
  }
  async fn abort_and_rollback(&mut self) -> PgResult<()> {
    Ok(())
  }
  fn guc_delta(&self) -> GucDelta {
    GucDelta::default()
  }
  async fn restore_guc_delta(&mut self, _: &GucDelta) -> PgResult<()> {
    Ok(())
  }
  async fn next_copy_out(&mut self, _: TimeoutBudget, _: &AbortToken) -> PgResult<CopyOutStep> {
    Ok(CopyOutStep::Done(String::from("COPY 0")))
  }
  async fn copy_in_data(&mut self, _: &[u8], _: TimeoutBudget, _: &AbortToken) -> PgResult<()> {
    Ok(())
  }
  async fn copy_in_finish(&mut self, _: TimeoutBudget, _: &AbortToken) -> PgResult<u64> {
    Ok(0)
  }
  async fn copy_in_abort(&mut self) -> PgResult<()> {
    Ok(())
  }
  async fn wait_notification(&mut self, abort: &AbortToken) {
    abort.aborted().await;
  }
  async fn mark_failed(&mut self) -> PgResult<()> {
    Ok(())
  }
  fn take_notification_li(&mut self) -> Vec<NotificationItem> {
    Vec::new()
  }
  fn has_listen(&self) -> bool {
    false
  }
  fn set_backend_pid(&mut self, _: u32) {}
  fn set_foreign_key_checks(&mut self, _: bool) {}
}

struct GateClient {
  io: TcpStream,
}

impl GateClient {
  async fn dial(addr: SocketAddr) -> io::Result<Self> {
    let mut io = TcpStream::connect(current_net_core(), addr).await?;
    let mut body = Vec::new();
    body.extend_from_slice(&(PROTOCOL_VERSION_3 as u32).to_be_bytes());
    body.extend_from_slice(b"user\0alice\0database\0appdb\0\0");
    let len = u32::try_from(body.len() + 4).expect("len");
    let mut pkt = Vec::with_capacity(body.len() + 4);
    pkt.extend_from_slice(&len.to_be_bytes());
    pkt.extend_from_slice(&body);
    io.write_all(pkt).await.0?;
    Ok(Self { io })
  }

  async fn send_all(&mut self, raw: Vec<u8>) -> io::Result<()> {
    self.io.write_all(raw).await.0?;
    Ok(())
  }

  async fn raw_frame(&mut self) -> io::Result<Vec<u8>> {
    let (res, head) = self.io.read_exact(vec![0_u8; 5]).await;
    res?;
    let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
    let (res, body) = self.io.read_exact(vec![0_u8; len - 4]).await;
    res?;
    let mut raw = head;
    raw.extend_from_slice(&body);
    Ok(raw)
  }
}

fn encode_fe(msg: &FeMessage<'_>) -> Vec<u8> {
  let mut raw = Vec::new();
  msg.encode(&mut raw).expect("encode fe");
  raw
}

fn assert_error_sqlstate(raw: &[u8], expected: &str) {
  assert_eq!(raw[0], b'E', "expected ErrorResponse frame");
  match BeMessage::parse_frame(raw).expect("valid error frame") {
    BeMessage::ErrorResponse(err) => {
      let resp: ErrorResponse<'_> = *err;
      assert_eq!(resp.sqlstate.as_str(), expected);
    }
    other => panic!("expected ErrorResponse, got {other:?}"),
  }
}

async fn open_gate_pair() -> io::Result<(
  GateClient,
  ActiveSession<MockPrepSession, NoopRepl>,
  Rc<RefCell<Trace>>,
)> {
  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    NetCfg {
      tls_mode: TlsMode::Allow,
      stream: StreamCfg::default(),
      ..NetCfg::default()
    },
  )
  .map_err(|e| io::Error::other(e.to_string()))?;
  let addr = listener
    .tcp_addr()
    .map_err(|e| io::Error::other(e.to_string()))?;
  let client = GateClient::dial(addr).await?;
  let Incoming::Conn(conn) = listener
    .accept()
    .await
    .map_err(|e| io::Error::other(e.to_string()))?
  else {
    return Err(io::Error::other("expected connection"));
  };
  let mut conn = *conn;
  conn
    .read_startup()
    .await
    .map_err(|e| io::Error::other(e.to_string()))?;
  let trace = Rc::new(RefCell::new(Trace::default()));
  let session = ActiveSession::<MockPrepSession, NoopRepl>::for_gate(
    conn,
    test_identity(),
    MockPrepSession {
      trace: Rc::clone(&trace),
    },
  )
  .map_err(|e| io::Error::other(e.to_string()))?;
  Ok((client, session, trace))
}

#[test]
fn prep_table_lru_touch_evict_and_slot_reuse() {
  let mut table = PrepTable::default();
  assert!(table.is_empty());
  assert_eq!(table.total_bytes(), 0);

  table.insert("s1".into(), PrepEntry::new("SELECT 1".to_owned(), vec![]));
  table.insert("s2".into(), PrepEntry::new("SELECT 2".to_owned(), vec![]));
  table.insert("s3".into(), PrepEntry::new("SELECT 3".to_owned(), vec![]));
  assert_eq!(table.len(), 3);

  assert!(table.touch("s1"));
  assert!(!table.touch("missing"));
  assert_eq!(
    table.get_touch("s2").map(|entry| entry.sql.as_str()),
    Some("SELECT 2")
  );
  let order: Vec<&str> = table.keys().map(LocalHipStr::as_str).collect();
  assert_eq!(order, vec!["s3", "s1", "s2"]);

  let (evicted_name, evicted_entry) = table.pop_lru().expect("evict s3");
  assert_eq!(evicted_name.as_str(), "s3");
  assert_eq!(evicted_entry.sql, "SELECT 3");
  assert_eq!(table.len(), 2);

  table.insert("s4".into(), PrepEntry::new("SELECT 4".to_owned(), vec![]));
  assert_eq!(table.slot_cap(), 3);

  let mut reordered = PrepTable::default();
  reordered.insert("s4".into(), PrepEntry::new("SELECT 4".to_owned(), vec![]));
  reordered.insert("s2".into(), PrepEntry::new("SELECT 2".to_owned(), vec![]));
  reordered.insert("s1".into(), PrepEntry::new("SELECT 1".to_owned(), vec![]));
  assert_eq!(table, reordered);

  assert!(table.remove("s1").is_some());
  assert!(table.remove("s1").is_none());
  assert_eq!(table.len(), 2);
}

#[test]
fn prep_table_upsert_shrinks_oversized_sql_and_tracks_bytes() {
  let mut table = PrepTable::default();
  let big_sql = "SELECT '".to_owned() + &"a".repeat(16 * 1024) + "'";
  prep_upsert(&mut table, "big", &big_sql, &[Oid::new(23); 128]);
  let big_bytes = table.total_bytes();
  assert!(big_bytes > 16 * 1024);

  prep_upsert(&mut table, "big", "SELECT 1", &[Oid::new(23)]);
  let small_bytes = table.total_bytes();
  assert!(small_bytes < big_bytes / 2);
  assert!(table.get("big").expect("entry").sql.capacity() <= 128);

  assert!(table.pop_lru().is_some());
  assert!(table.is_empty());
  assert_eq!(table.total_bytes(), 0);
}

#[test]
fn prep_table_byte_cap_evicts_coldest_entries() {
  let mut table = PrepTable::default();
  let chunk_sql = "SELECT '".to_owned() + &"x".repeat(512 * 1024) + "'";
  for idx in 0..8 {
    let stmt = format!("s{idx}");
    let need = PrepTable::estimate_bytes(stmt.len(), chunk_sql.len(), 0);
    while !table.is_empty()
      && (table.len() >= PrepTable::CAP
        || table.total_bytes().saturating_add(need) > PrepTable::BYTE_CAP)
    {
      table.pop_lru();
    }
    prep_upsert(&mut table, &stmt, &chunk_sql, &[]);
  }
  assert!(table.total_bytes() <= PrepTable::BYTE_CAP);
  assert!(table.len() < 8);
  assert!(!table.contains_key("s0"));
  assert!(table.contains_key("s7"));
}

#[hio::test]
async fn oversized_single_parse_returns_54000_on_do_parse_without_clearing_cache() -> io::Result<()>
{
  let (mut client, mut session, trace) = open_gate_pair().await?;

  let keep_parse = encode_fe(&FeMessage::Parse(
    ParseMessage {
      statement: "keep",
      query: "SELECT 1",
      param_oid_li: Vec::new().into(),
    }
    .into(),
  ));
  assert!(
    !session
      .dispatch_frame(keep_parse[0], &keep_parse[5..])
      .await
      .expect("parse keep")
  );
  assert!(!session.dispatch_frame(b'S', &[]).await.expect("sync"));
  session.flush().await.expect("flush");
  assert_eq!(client.raw_frame().await?[0], b'1');
  assert_eq!(client.raw_frame().await?[0], b'Z');

  let oversized_sql = "SELECT '".to_owned() + &"a".repeat(PrepTable::BYTE_CAP + 1024) + "'";
  let big_parse = encode_fe(&FeMessage::Parse(
    ParseMessage {
      statement: "too_big",
      query: &oversized_sql,
      param_oid_li: Vec::new().into(),
    }
    .into(),
  ));
  assert!(
    !session
      .dispatch_frame(big_parse[0], &big_parse[5..])
      .await
      .expect("oversized parse")
  );
  assert!(!session.dispatch_frame(b'S', &[]).await.expect("sync"));
  session.flush().await.expect("flush");
  let err_frame = client.raw_frame().await?;
  assert_error_sqlstate(&err_frame, "54000");
  assert_eq!(client.raw_frame().await?[0], b'Z');

  let bind_keep = encode_fe(&FeMessage::Bind(
    BindMessage {
      portal: "p_keep",
      statement: "keep",
      param_format_li: Vec::new().into(),
      param_li: Vec::new().into(),
      result_format_li: Vec::new().into(),
    }
    .into(),
  ));
  let exec_keep = encode_fe(&FeMessage::Execute(ExecuteMessage {
    portal: "p_keep",
    max_row: 0,
  }));
  assert!(
    !session
      .dispatch_frame(bind_keep[0], &bind_keep[5..])
      .await
      .expect("bind keep")
  );
  assert!(
    !session
      .dispatch_frame(exec_keep[0], &exec_keep[5..])
      .await
      .expect("exec keep")
  );
  assert!(!session.dispatch_frame(b'S', &[]).await.expect("sync"));
  session.flush().await.expect("flush");
  assert_eq!(client.raw_frame().await?[0], b'2');
  assert_eq!(client.raw_frame().await?[0], b'C');
  assert_eq!(client.raw_frame().await?[0], b'Z');
  assert!(trace.borrow().closed.is_empty());
  Ok(())
}

#[hio::test]
async fn oversized_single_parse_returns_54000_on_buffered_parse_without_clearing_cache()
-> io::Result<()> {
  let (mut client, session, trace) = open_gate_pair().await?;
  let srv = spawn_local(async move { session.run().await });

  let mut batch1 = encode_fe(&FeMessage::Parse(
    ParseMessage {
      statement: "keep",
      query: "SELECT 1",
      param_oid_li: Vec::new().into(),
    }
    .into(),
  ));
  batch1.extend_from_slice(&encode_fe(&FeMessage::Sync));
  client.send_all(batch1).await?;
  assert_eq!(client.raw_frame().await?[0], b'1');
  assert_eq!(client.raw_frame().await?[0], b'Z');

  let oversized_sql = "SELECT '".to_owned() + &"b".repeat(PrepTable::BYTE_CAP + 1024) + "'";
  let mut batch2 = encode_fe(&FeMessage::Parse(
    ParseMessage {
      statement: "too_big",
      query: &oversized_sql,
      param_oid_li: Vec::new().into(),
    }
    .into(),
  ));
  batch2.extend_from_slice(&encode_fe(&FeMessage::Sync));
  client.send_all(batch2).await?;
  let err_frame = client.raw_frame().await?;
  assert_error_sqlstate(&err_frame, "54000");
  assert_eq!(client.raw_frame().await?[0], b'Z');

  let mut batch3 = encode_fe(&FeMessage::Bind(
    BindMessage {
      portal: "p_keep",
      statement: "keep",
      param_format_li: Vec::new().into(),
      param_li: Vec::new().into(),
      result_format_li: Vec::new().into(),
    }
    .into(),
  ));
  batch3.extend_from_slice(&encode_fe(&FeMessage::Execute(ExecuteMessage {
    portal: "p_keep",
    max_row: 0,
  })));
  batch3.extend_from_slice(&encode_fe(&FeMessage::Sync));
  client.send_all(batch3).await?;
  assert_eq!(client.raw_frame().await?[0], b'2');
  assert_eq!(client.raw_frame().await?[0], b'C');
  assert_eq!(client.raw_frame().await?[0], b'Z');

  client.send_all(encode_fe(&FeMessage::Terminate)).await?;
  assert!(srv.await.expect("join").is_ok());
  assert!(trace.borrow().closed.is_empty());
  Ok(())
}

#[hio::test]
async fn gv5_08_failing_parse_at_capacity_preserves_existing_statements() -> io::Result<()> {
  let (mut client, session, trace) = open_gate_pair().await?;
  let srv = spawn_local(async move { session.run().await });

  let mut fill = Vec::new();
  for i in 0..PrepTable::CAP {
    let stmt = format!("s{i}");
    fill.extend_from_slice(&encode_fe(&FeMessage::Parse(
      ParseMessage {
        statement: &stmt,
        query: "SELECT 1",
        param_oid_li: Vec::new().into(),
      }
      .into(),
    )));
  }
  fill.extend_from_slice(&encode_fe(&FeMessage::Sync));
  client.send_all(fill).await?;
  for _ in 0..PrepTable::CAP {
    assert_eq!(client.raw_frame().await?[0], b'1');
  }
  assert_eq!(client.raw_frame().await?[0], b'Z');

  let mut bad = encode_fe(&FeMessage::Parse(
    ParseMessage {
      statement: "bad",
      query: "BAD SQL",
      param_oid_li: Vec::new().into(),
    }
    .into(),
  ));
  bad.extend_from_slice(&encode_fe(&FeMessage::Sync));
  client.send_all(bad).await?;
  let err_frame = client.raw_frame().await?;
  assert_error_sqlstate(&err_frame, "42601");
  assert_eq!(client.raw_frame().await?[0], b'Z');
  assert!(trace.borrow().closed.is_empty());

  let mut check_s0 = encode_fe(&FeMessage::Bind(
    BindMessage {
      portal: "p0",
      statement: "s0",
      param_format_li: Vec::new().into(),
      param_li: Vec::new().into(),
      result_format_li: Vec::new().into(),
    }
    .into(),
  ));
  check_s0.extend_from_slice(&encode_fe(&FeMessage::Execute(ExecuteMessage {
    portal: "p0",
    max_row: 0,
  })));
  check_s0.extend_from_slice(&encode_fe(&FeMessage::Sync));
  client.send_all(check_s0).await?;
  assert_eq!(client.raw_frame().await?[0], b'2');
  assert_eq!(client.raw_frame().await?[0], b'C');
  assert_eq!(client.raw_frame().await?[0], b'Z');

  client.send_all(encode_fe(&FeMessage::Terminate)).await?;
  assert!(srv.await.expect("join").is_ok());
  Ok(())
}

#[hio::test]
async fn gv5_08_eviction_protects_statement_bound_to_active_portal() -> io::Result<()> {
  let (mut client, session, trace) = open_gate_pair().await?;
  let srv = spawn_local(async move { session.run().await });

  let mut init = encode_fe(&FeMessage::Parse(
    ParseMessage {
      statement: "pinned",
      query: "SELECT 1",
      param_oid_li: Vec::new().into(),
    }
    .into(),
  ));
  init.extend_from_slice(&encode_fe(&FeMessage::Bind(
    BindMessage {
      portal: "p_pin",
      statement: "pinned",
      param_format_li: Vec::new().into(),
      param_li: Vec::new().into(),
      result_format_li: Vec::new().into(),
    }
    .into(),
  )));
  init.extend_from_slice(&encode_fe(&FeMessage::Sync));
  client.send_all(init).await?;
  assert_eq!(client.raw_frame().await?[0], b'1');
  assert_eq!(client.raw_frame().await?[0], b'2');
  assert_eq!(client.raw_frame().await?[0], b'Z');

  let mut flood = Vec::new();
  for i in 0..PrepTable::CAP {
    let stmt = format!("f{i}");
    flood.extend_from_slice(&encode_fe(&FeMessage::Parse(
      ParseMessage {
        statement: &stmt,
        query: "SELECT 1",
        param_oid_li: Vec::new().into(),
      }
      .into(),
    )));
  }
  flood.extend_from_slice(&encode_fe(&FeMessage::Sync));
  client.send_all(flood).await?;
  for _ in 0..PrepTable::CAP {
    assert_eq!(client.raw_frame().await?[0], b'1');
  }
  assert_eq!(client.raw_frame().await?[0], b'Z');

  assert!(!trace.borrow().closed.iter().any(|s| s == "pinned"));
  assert_eq!(trace.borrow().closed.as_slice(), &["f0"]);

  let mut exec_pin = encode_fe(&FeMessage::Execute(ExecuteMessage {
    portal: "p_pin",
    max_row: 0,
  }));
  exec_pin.extend_from_slice(&encode_fe(&FeMessage::Sync));
  client.send_all(exec_pin).await?;
  assert_eq!(client.raw_frame().await?[0], b'C');
  assert_eq!(client.raw_frame().await?[0], b'Z');

  client.send_all(encode_fe(&FeMessage::Terminate)).await?;
  assert!(srv.await.expect("join").is_ok());
  Ok(())
}

#[hio::test]
async fn gv5_08_pinned_byte_cap_rejects_parse_with_54000_before_session_parse() -> io::Result<()> {
  let (mut client, session, trace) = open_gate_pair().await?;
  let srv = spawn_local(async move { session.run().await });

  let big_sql = "SELECT '".to_owned() + &"x".repeat(PrepTable::BYTE_CAP - 1024) + "'";
  let mut init = encode_fe(&FeMessage::Parse(
    ParseMessage {
      statement: "pinned_big",
      query: &big_sql,
      param_oid_li: Vec::new().into(),
    }
    .into(),
  ));
  init.extend_from_slice(&encode_fe(&FeMessage::Bind(
    BindMessage {
      portal: "p_big",
      statement: "pinned_big",
      param_format_li: Vec::new().into(),
      param_li: Vec::new().into(),
      result_format_li: Vec::new().into(),
    }
    .into(),
  )));
  init.extend_from_slice(&encode_fe(&FeMessage::Sync));
  client.send_all(init).await?;
  assert_eq!(client.raw_frame().await?[0], b'1');
  assert_eq!(client.raw_frame().await?[0], b'2');
  assert_eq!(client.raw_frame().await?[0], b'Z');

  let second_sql = "SELECT '".to_owned() + &"y".repeat(2048) + "'";
  let mut over = encode_fe(&FeMessage::Parse(
    ParseMessage {
      statement: "cannot_fit",
      query: &second_sql,
      param_oid_li: Vec::new().into(),
    }
    .into(),
  ));
  over.extend_from_slice(&encode_fe(&FeMessage::Sync));
  client.send_all(over).await?;
  let err_frame = client.raw_frame().await?;
  assert_error_sqlstate(&err_frame, "54000");
  assert_eq!(client.raw_frame().await?[0], b'Z');
  assert!(!trace.borrow().parsed.contains("cannot_fit"));
  assert!(trace.borrow().closed.is_empty());

  client.send_all(encode_fe(&FeMessage::Terminate)).await?;
  assert!(srv.await.expect("join").is_ok());
  Ok(())
}

#[test]
fn gv5_76_recycle_bind_value_list_preserves_spilled_capacity() {
  let payload = [1_u8, 2, 3];
  let mut src: BindValueList<'_> = BindValueList::default();
  for _ in 0..16 {
    src.push(Some(&payload[..]));
  }
  let cap_before = src.capacity();
  let recycled: BindValueList<'static> = recycle_bind_value_list(&mut src, 512, 64);
  assert!(recycled.is_empty());
  assert!(recycled.spilled());
  assert!(recycled.capacity() >= cap_before);

  let mut oversized: BindValueList<'_> = BindValueList::default();
  for _ in 0..600 {
    oversized.push(Some(&payload[..]));
  }
  let trimmed: BindValueList<'static> = recycle_bind_value_list(&mut oversized, 512, 64);
  assert!(trimmed.is_empty());
  assert!(trimmed.spilled());
  assert!(trimmed.capacity() >= 64);
  assert!(trimmed.capacity() <= 128);
}
