//! Zero-allocation regression checks for SQL classification fast paths and
//! `Describe` on non-`SHOW` DML (`INSERT` / `UPDATE` / `DELETE`) and `SHOW`.

use core::{
  alloc::{GlobalAlloc, Layout},
  cell::Cell,
};
use std::{
  alloc::System,
  borrow::Cow,
  io,
  net::{Ipv4Addr, SocketAddr},
};

use anydb_base::{Oid, TimeoutBudget, TimeoutCfg};
use anydb_pg_net::{NetCfg, StreamCfg};
use anydb_pg_proto::{
  BindReq, CopyOutStep, DescribeMessage, ExecOutput, FeMessage, FieldDescription, GucDelta,
  NotificationItem, PROTOCOL_VERSION_3, ParseMessage, PgResult, ReplFrame, ReplHandlerSpi,
  ReplOutcome, ReplStreamSpi, SqlSessionSpi, StatementOrPortal, StmtDescription, TransactionStatus,
};
use anydb_pg_server::{
  ActiveSession, Incoming, Listener, show_setting_key, sql_is_batchable, sql_syncs_guc,
};
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::{DatabaseId, EngineId, PrincipalId, TenantId};
use hio::{current_net_core, tcp::TcpStream};
use hio_buf::{ReadRentExt, WriteRentExt};
use hio_conn::TlsMode;
use hio_sync::AbortToken;

thread_local! {
  static ARMED: Cell<bool> = const { Cell::new(false) };
  static ALLOC_CNT: Cell<usize> = const { Cell::new(0) };
}

struct Counting;

// SAFETY: forwards every allocation call verbatim to `System` while tracking
// thread-local allocation counts when armed.
unsafe impl GlobalAlloc for Counting {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    record();
    // SAFETY: caller upholds `GlobalAlloc::alloc`.
    unsafe { System.alloc(layout) }
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    record();
    // SAFETY: caller upholds `GlobalAlloc::alloc_zeroed`.
    unsafe { System.alloc_zeroed(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: pointer was allocated by `System` with `layout`.
    unsafe { System.dealloc(ptr, layout) };
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    record();
    // SAFETY: caller upholds `GlobalAlloc::realloc`.
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}

#[global_allocator]
static ALLOC: Counting = Counting;

fn record() {
  if ARMED.try_with(Cell::get).unwrap_or(false) {
    let _ = ALLOC_CNT.try_with(|cnt| cnt.set(cnt.get() + 1));
  }
}

fn arm() -> usize {
  let base = ALLOC_CNT.with(Cell::get);
  ARMED.with(|armed| armed.set(true));
  base
}

fn disarm(base: usize) -> usize {
  ARMED.with(|armed| armed.set(false));
  ALLOC_CNT.with(Cell::get) - base
}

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

struct DescribeMockSession;

impl SqlSessionSpi for DescribeMockSession {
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
    Ok(vec![ExecOutput::Command {
      cmd_tag: Cow::Borrowed("OK"),
    }])
  }
  async fn parse(
    &mut self,
    _: &str,
    _: &str,
    _: &[Oid],
    _: TimeoutBudget,
    _: &AbortToken,
  ) -> PgResult<()> {
    Ok(())
  }
  async fn bind(&mut self, _: BindReq<'_>) -> PgResult<()> {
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
      cmd_tag: Cow::Borrowed("INSERT 0 1"),
    })
  }
  async fn close_stmt(&mut self, _: &str) -> PgResult<()> {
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

#[test]
fn sql_text_fast_paths_do_not_allocate_on_plain_queries() {
  let base = arm();
  for sql in [
    "SELECT 1",
    "INSERT INTO t VALUES (1, 'a')",
    "UPDATE t SET a = 2 WHERE id = 1",
    "DELETE FROM t WHERE id = 1",
    "BEGIN",
    "SET work_mem = '4MB'",
    "SET CONSTRAINTS ALL IMMEDIATE",
  ] {
    let _ = sql_is_batchable(sql);
    let _ = sql_syncs_guc(sql);
  }
  assert_eq!(show_setting_key("INSERT INTO t VALUES (1)"), None);
  assert_eq!(show_setting_key("UPDATE t SET v = 1"), None);
  assert_eq!(show_setting_key("DELETE FROM t WHERE id = 1"), None);
  assert_eq!(show_setting_key("SHOW ALL"), None);
  let allocs = disarm(base);
  assert_eq!(
    allocs, 0,
    "plain SQL gate scanners allocated {allocs} times"
  );
}

#[hio::test]
async fn describe_non_show_dml_and_canonical_show_are_zero_alloc() -> io::Result<()> {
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
  let mut client = GateClient::dial(addr).await?;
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
  let mut session = ActiveSession::<DescribeMockSession, NoopRepl>::for_gate(
    conn,
    test_identity(),
    DescribeMockSession,
  )
  .map_err(|e| io::Error::other(e.to_string()))?;

  // Warm the prepared-statement table and outbound write block.
  for (name, sql) in [
    ("ins", "INSERT INTO t VALUES (1)"),
    ("upd", "UPDATE t SET v = 1"),
    ("del", "DELETE FROM t WHERE id = 1"),
    ("sh1", "SHOW search_path"),
    ("sh2", "SHOW TimeZone"),
    ("sh3", "SHOW TRANSACTION ISOLATION LEVEL"),
  ] {
    let raw = encode_fe(&FeMessage::Parse(
      ParseMessage {
        statement: name,
        query: sql,
        param_oid_li: Vec::new().into(),
      }
      .into(),
    ));
    assert!(
      !session
        .dispatch_frame(raw[0], &raw[5..])
        .await
        .expect("parse")
    );
  }
  assert!(!session.dispatch_frame(b'S', &[]).await.expect("sync"));
  session.flush().await.expect("flush");
  for expected_tag in *b"111111Z" {
    assert_eq!(client.raw_frame().await?[0], expected_tag);
  }

  let desc_ins = encode_fe(&FeMessage::Describe(DescribeMessage {
    target: StatementOrPortal::Statement,
    name: "ins",
  }));
  let desc_upd = encode_fe(&FeMessage::Describe(DescribeMessage {
    target: StatementOrPortal::Statement,
    name: "upd",
  }));
  let desc_del = encode_fe(&FeMessage::Describe(DescribeMessage {
    target: StatementOrPortal::Statement,
    name: "del",
  }));
  let desc_sh1 = encode_fe(&FeMessage::Describe(DescribeMessage {
    target: StatementOrPortal::Statement,
    name: "sh1",
  }));
  let desc_sh2 = encode_fe(&FeMessage::Describe(DescribeMessage {
    target: StatementOrPortal::Statement,
    name: "sh2",
  }));
  let desc_sh3 = encode_fe(&FeMessage::Describe(DescribeMessage {
    target: StatementOrPortal::Statement,
    name: "sh3",
  }));

  let base = arm();
  for frame in [
    &desc_ins, &desc_upd, &desc_del, &desc_sh1, &desc_sh2, &desc_sh3,
  ] {
    assert!(
      !session
        .dispatch_frame(frame[0], &frame[5..])
        .await
        .expect("desc")
    );
  }
  assert!(!session.dispatch_frame(b'S', &[]).await.expect("sync"));
  let alloc_cnt = disarm(base);
  assert_eq!(
    alloc_cnt, 0,
    "Describe for INSERT/UPDATE/DELETE and canonical SHOW allocated {alloc_cnt} times"
  );
  session.flush().await.expect("flush");
  for expected_tag in *b"tntntntTtTtTZ" {
    assert_eq!(client.raw_frame().await?[0], expected_tag);
  }
  Ok(())
}
