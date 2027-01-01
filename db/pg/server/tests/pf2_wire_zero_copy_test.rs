//! Regression tests for `PF2_05` `Bind` scratch reuse across mixed parameter
//! counts and zero-box `send_diag` exact wire output.

use core::{
  alloc::{GlobalAlloc, Layout},
  cell::Cell,
};
use std::{
  alloc::System,
  borrow::Cow,
  cell::RefCell,
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_base::{Oid, PgDiag, TimeoutBudget, TimeoutCfg};
use anydb_pg_net::{NetCfg, StreamCfg};
use anydb_pg_proto::{
  BeMessage, BindMessage, BindReq, CopyOutStep, ErrorResponse, ExecOutput, FeMessage,
  FieldDescription, FormatCode, GucDelta, NotificationItem, PROTOCOL_VERSION_3, ParseMessage,
  PgResult, ReplFrame, ReplHandlerSpi, ReplOutcome, ReplStreamSpi, RowBatch, Severity,
  SqlSessionSpi, SqlState, StmtDescription, TransactionStatus,
};
use anydb_pg_server::{ActiveSession, Incoming, Listener};
use anydb_spi_tenant::SessionIdentity;
use anydb_spi_type::{DatabaseId, EngineId, PrincipalId, SqlType, TenantId};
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

struct AllocPause {
  was_armed: bool,
}

impl AllocPause {
  fn new() -> Self {
    let was_armed = ARMED.with(Cell::get);
    if was_armed {
      ARMED.with(|armed| armed.set(false));
    }
    Self { was_armed }
  }
}

impl Drop for AllocPause {
  fn drop(&mut self) {
    if self.was_armed {
      ARMED.with(|armed| armed.set(true));
    }
  }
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
  async fn next_frame<'s>(&'s mut self, _abort: &AbortToken) -> PgResult<Option<ReplFrame<'s>>> {
    Ok(None)
  }
  async fn on_standby_status(&mut self, _data: &[u8], _abort: &AbortToken) -> PgResult<()> {
    Ok(())
  }
  async fn finish(&mut self, _abort: &AbortToken) -> PgResult<()> {
    Ok(())
  }
}

impl ReplHandlerSpi for NoopRepl {
  type Stream = NoopStream;
  async fn cleanup(&mut self) {}
  async fn handle_command<'s>(
    &'s mut self,
    _session: &SessionIdentity,
    _cmd: &str,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<ReplOutcome<'s, Self::Stream>> {
    Ok(ReplOutcome::Done { tag: "OK" })
  }
}

#[derive(Default)]
struct SessionTrace {
  bound_li: Vec<(usize, usize, usize)>,
  next_diag: Option<PgDiag>,
}

struct MockGateSession {
  trace: Rc<RefCell<SessionTrace>>,
}

impl SqlSessionSpi for MockGateSession {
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
    _sql: &str,
    _timeout: TimeoutBudget,
    _abort: &AbortToken,
  ) -> PgResult<Vec<ExecOutput<'s>>> {
    let _pause = AllocPause::new();
    if let Some(diag) = self.trace.borrow_mut().next_diag.take() {
      return Err(Box::new(diag));
    }
    Ok(vec![ExecOutput::RowSet(RowBatch {
      col_li: vec![FieldDescription::new("v", SqlType::Text, FormatCode::Text)],
      row_li: vec![Cow::Owned(vec![Some(b"ok".as_slice())])],
      cmd_tag: Cow::Borrowed("SELECT 1"),
      suspended: false,
    })])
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
  async fn bind(&mut self, req: BindReq<'_>) -> PgResult<()> {
    let _pause = AllocPause::new();
    self.trace.borrow_mut().bound_li.push((
      req.param_format_li.len(),
      req.param_val_li.len(),
      req.result_format_li.len(),
    ));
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
      cmd_tag: Cow::Borrowed("SELECT 0"),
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

async fn open_gate_session() -> io::Result<(
  GateClient,
  ActiveSession<MockGateSession, NoopRepl>,
  Rc<RefCell<SessionTrace>>,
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
  let trace = Rc::new(RefCell::new(SessionTrace::default()));
  let session = ActiveSession::<MockGateSession, NoopRepl>::for_gate(
    conn,
    test_identity(),
    MockGateSession {
      trace: Rc::clone(&trace),
    },
  )
  .map_err(|e| io::Error::other(e.to_string()))?;
  Ok((client, session, trace))
}

fn encode_fe(msg: &FeMessage<'_>) -> Vec<u8> {
  let mut raw = Vec::new();
  msg.encode(&mut raw).expect("encode fe");
  raw
}

fn make_bind_body(
  portal: &str,
  stmt: &str,
  param_fmt_cnt: usize,
  param_cnt: usize,
  res_fmt_cnt: usize,
) -> (u8, Vec<u8>) {
  let p_fmt = vec![FormatCode::Binary; param_fmt_cnt];
  let r_fmt = vec![FormatCode::Text; res_fmt_cnt];
  let params: Vec<Option<&[u8]>> = (0..param_cnt)
    .map(|idx| (idx % 3 != 1).then_some(b"val".as_slice()))
    .collect();
  let raw = encode_fe(&FeMessage::Bind(
    BindMessage {
      portal,
      statement: stmt,
      param_format_li: p_fmt.into(),
      param_li: params.into(),
      result_format_li: r_fmt.into(),
    }
    .into(),
  ));
  (raw[0], raw[5..].to_vec())
}

#[hio::test]
async fn bind_scratch_reuse_across_mixed_param_counts() -> io::Result<()> {
  let (mut client, mut session, trace) = open_gate_session().await?;
  let parse_raw = encode_fe(&FeMessage::Parse(
    ParseMessage {
      statement: "s_mix",
      query: "SELECT 1",
      param_oid_li: vec![Oid::new(23); 16].into(),
    }
    .into(),
  ));
  let bind_16 = make_bind_body("p0", "s_mix", 4, 16, 4);
  let bind_3 = make_bind_body("p0", "s_mix", 1, 3, 1);
  let bind_0 = make_bind_body("p0", "s_mix", 0, 0, 0);
  let bind_600 = make_bind_body("p0", "s_mix", 600, 600, 600);
  let bind_32 = make_bind_body("p0", "s_mix", 4, 32, 4);

  // Warm up with 16 parameters (>8 inline) and >2 formats, plus Sync.
  assert!(
    !session
      .dispatch_frame(parse_raw[0], &parse_raw[5..])
      .await
      .expect("parse")
  );
  assert!(
    !session
      .dispatch_frame(bind_16.0, &bind_16.1)
      .await
      .expect("bind16")
  );
  assert!(!session.dispatch_frame(b'S', &[]).await.expect("sync"));
  session.flush().await.expect("flush");
  for expected_tag in *b"12Z" {
    assert_eq!(client.raw_frame().await?[0], expected_tag);
  }

  // Mixed param counts (16 -> 3 -> 0 -> 16) reuse the spilled scratch with zero allocations.
  let base = arm();
  for (tag, body) in [&bind_16, &bind_3, &bind_0, &bind_16] {
    assert!(!session.dispatch_frame(*tag, body).await.expect("bind"));
  }
  assert!(!session.dispatch_frame(b'S', &[]).await.expect("sync"));
  let alloc_cnt = disarm(base);
  assert_eq!(
    alloc_cnt, 0,
    "mixed-count Bind reuse allocated {alloc_cnt} times"
  );
  session.flush().await.expect("flush");
  for expected_tag in *b"2222Z" {
    assert_eq!(client.raw_frame().await?[0], expected_tag);
  }

  // Oversized Bind (>512) triggers bounded high-water trim; subsequent 32/3/16-param Binds
  // reuse the trimmed buffer with zero allocations.
  assert!(
    !session
      .dispatch_frame(bind_600.0, &bind_600.1)
      .await
      .expect("bind600")
  );
  assert!(
    !session
      .dispatch_frame(bind_32.0, &bind_32.1)
      .await
      .expect("bind32 warm")
  );
  assert!(!session.dispatch_frame(b'S', &[]).await.expect("sync"));
  session.flush().await.expect("flush");
  for expected_tag in *b"22Z" {
    assert_eq!(client.raw_frame().await?[0], expected_tag);
  }

  let base_after_trim = arm();
  for (tag, body) in [&bind_32, &bind_3, &bind_16] {
    assert!(!session.dispatch_frame(*tag, body).await.expect("bind"));
  }
  assert!(!session.dispatch_frame(b'S', &[]).await.expect("sync"));
  let alloc_after_trim = disarm(base_after_trim);
  assert_eq!(
    alloc_after_trim, 0,
    "Bind reuse after high-water trim allocated {alloc_after_trim} times"
  );
  session.flush().await.expect("flush");
  for expected_tag in *b"222Z" {
    assert_eq!(client.raw_frame().await?[0], expected_tag);
  }

  assert_eq!(
    trace.borrow().bound_li,
    vec![
      (4, 16, 4),
      (4, 16, 4),
      (1, 3, 1),
      (0, 0, 0),
      (4, 16, 4),
      (600, 600, 600),
      (4, 32, 4),
      (4, 32, 4),
      (1, 3, 1),
      (4, 16, 4),
    ]
  );
  Ok(())
}

#[hio::test]
async fn send_diag_exact_wire_output_and_zero_alloc_fast_path() -> io::Result<()> {
  let (mut client, mut session, trace) = open_gate_session().await?;

  // Warm the channel's outbound write block once.
  let warm_q = encode_fe(&FeMessage::Query { query: "SELECT 1" });
  assert!(
    !session
      .dispatch_frame(warm_q[0], &warm_q[5..])
      .await
      .expect("warm")
  );
  session.flush().await.expect("flush");
  for expected_tag in *b"TDCZ" {
    assert_eq!(client.raw_frame().await?[0], expected_tag);
  }

  // Case 1: Full PgDiag (< 512 bytes) encodes with zero heap allocations and exact wire bytes.
  let full_diag = PgDiag::new("23505", "duplicate key value violates unique constraint")
    .with_detail("Key (id)=(1) already exists.")
    .with_hint("Use ON CONFLICT.")
    .with_position(17)
    .with_schema("public")
    .with_table("users")
    .with_column("id")
    .with_datatype("int4")
    .with_constraint("users_pkey");

  let mut expected_full = Vec::new();
  BeMessage::ErrorResponse(Box::new(ErrorResponse {
    severity: Severity::Error,
    sqlstate: SqlState::parse("23505").expect("sqlstate"),
    message: &full_diag.message,
    detail: full_diag.detail.as_deref(),
    hint: full_diag.hint.as_deref(),
    position: full_diag.position,
    schema: full_diag.schema.as_deref(),
    table: full_diag.table.as_deref(),
    column: full_diag.column.as_deref(),
    data_type: full_diag.datatype.as_deref(),
    constraint: full_diag.constraint.as_deref(),
    ..ErrorResponse::default()
  }))
  .encode(&mut expected_full)
  .expect("encode expected");

  let base = arm();
  session
    .send_diag_for_gate(&full_diag, Severity::Error)
    .expect("send_diag");
  let alloc_cnt = disarm(base);
  assert_eq!(
    alloc_cnt, 0,
    "send_diag fast path allocated {alloc_cnt} times"
  );
  session.flush().await.expect("flush");
  assert_eq!(client.raw_frame().await?, expected_full);

  trace.borrow_mut().next_diag = Some(full_diag);
  let err_q = encode_fe(&FeMessage::Query { query: "SELECT 1" });
  assert!(
    !session
      .dispatch_frame(err_q[0], &err_q[5..])
      .await
      .expect("err_q")
  );
  session.flush().await.expect("flush");
  assert_eq!(client.raw_frame().await?, expected_full);
  assert_eq!(client.raw_frame().await?[0], b'Z');

  // Case 2: Invalid sqlstate falls back to XX000, and oversized (>512 bytes) spills cleanly.
  let long_msg = "m".repeat(700);
  let long_detail = "d".repeat(300);
  let big_diag = PgDiag::new("BAD!", long_msg.clone()).with_detail(long_detail.clone());
  let mut expected_big = Vec::new();
  BeMessage::ErrorResponse(Box::new(ErrorResponse {
    severity: Severity::Error,
    sqlstate: SqlState::INTERNAL_ERROR,
    message: &long_msg,
    detail: Some(&long_detail),
    ..ErrorResponse::default()
  }))
  .encode(&mut expected_big)
  .expect("encode big expected");

  trace.borrow_mut().next_diag = Some(big_diag.clone());
  assert!(
    !session
      .dispatch_frame(err_q[0], &err_q[5..])
      .await
      .expect("big1")
  );
  session.flush().await.expect("flush");
  assert_eq!(client.raw_frame().await?, expected_big);
  assert_eq!(client.raw_frame().await?[0], b'Z');

  // Second oversized diagnostic reuses the thread-local heap scratch with zero allocations.
  let base_big = arm();
  session
    .send_diag_for_gate(&big_diag, Severity::Error)
    .expect("big2");
  let big_allocs = disarm(base_big);
  assert_eq!(
    big_allocs, 0,
    "oversized send_diag reallocated {big_allocs} times"
  );
  session.flush().await.expect("flush");
  assert_eq!(client.raw_frame().await?, expected_big);

  // Case 3: Warning severity (SET LOCAL outside transaction) matches wire encoding.
  let warn_q = encode_fe(&FeMessage::Query {
    query: "SET LOCAL work_mem = '4MB'",
  });
  let mut expected_warn = Vec::new();
  BeMessage::ErrorResponse(Box::new(ErrorResponse::new(
    Severity::Warning,
    SqlState::parse("25P01").expect("25P01"),
    "SET LOCAL can only be used in transaction blocks",
  )))
  .encode(&mut expected_warn)
  .expect("encode warn");
  assert!(
    !session
      .dispatch_frame(warn_q[0], &warn_q[5..])
      .await
      .expect("warn_q")
  );
  session.flush().await.expect("flush");
  assert_eq!(client.raw_frame().await?, expected_warn);
  for expected_tag in *b"TDCZ" {
    assert_eq!(client.raw_frame().await?[0], expected_tag);
  }
  Ok(())
}
