//! Regression tests for `PF2_05` zero-copy `Parse`, `Bind`, and single-statement
//! `Query` framing over the real TCP `Server::run` / `serve_wire_batch` loop.

use core::str::from_utf8;
use std::{
  borrow::Cow,
  cell::RefCell,
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_base::{Oid, TimeoutBudget, TimeoutCfg};
use anydb_net::Shutdown;
use anydb_pg_net::{NetCfg, StreamCfg};
use anydb_pg_proto::{
  AuthLookup, BeMessage, BindMessage, BindReq, ClientExchange, CopyOutStep, DescribeMessage,
  ExecOutput, ExecuteMessage, FeMessage, FieldDescription, FormatCode, GucDelta, NotificationItem,
  PROTOCOL_VERSION_3, ParseMessage, PgResult, ReplFrame, ReplHandlerSpi, ReplOutcome,
  ReplStreamSpi, RowBatch, SCRAM_DEFAULT_ITERATION, SCRAM_SHA_256, SaslInitialResponse,
  SaslResponse, ServerSecret, SqlSessionSpi, StatementOrPortal, StmtDescription, TransactionStatus,
};
use anydb_pg_server::{
  Listener, Server, ServerCfg, SessionOpenSpi,
  cluster::{CancelListenerSpi, ClusterHookSpi, NotifyListenerSpi, WireCancel},
};
use anydb_spi_tenant::{
  AuthSession, CapMask, ConnLease, EngineAuthSpi, EngineLoginReq, SessionIdentity, TenantErr,
  TenantGate, TenantResult,
};
use anydb_spi_type::{
  DatabaseId, DeadlineMs, EngineId, PrincipalId, ResourceId, SqlType, TenantId,
};
use hio::{current_net_core, spawn_local, tcp::TcpStream};
use hio_buf::{ReadRentExt, WriteRentExt};
use hio_conn::TlsMode;
use hio_sync::AbortToken;

const TEST_USER: &str = "alice";
const TEST_ORG: &str = "acme";
const TEST_DB: &str = "appdb";
const TEST_PASS: &str = "pf2-batch-secret";

fn test_identity() -> SessionIdentity {
  SessionIdentity {
    engine_id: EngineId::PG,
    tenant_id: TenantId::new(7).expect("tenant"),
    tenant_name: TEST_ORG.into(),
    db_id: DatabaseId::new(9),
    db_name: TEST_DB.into(),
    principal_id: PrincipalId::new(3).expect("principal"),
    principal_name: TEST_USER.into(),
    is_superuser: false,
    is_system: false,
    can_replicate: false,
    require_tls: false,
    timeout_ceiling_ms: u64::MAX,
  }
}

struct MockAuth {
  verifier: Vec<u8>,
}

impl MockAuth {
  fn new() -> Self {
    let secret = ServerSecret::from_password(
      TEST_PASS.as_bytes(),
      b"0123456789abcdef",
      SCRAM_DEFAULT_ITERATION,
    )
    .expect("scram secret");
    Self {
      verifier: secret.encode().into_bytes(),
    }
  }
}

impl EngineAuthSpi for MockAuth {
  type Lookup = AuthLookup;
  fn check_gate(&self, _: TenantId) -> TenantGate {
    TenantGate::default()
  }
  async fn authorize(
    &self,
    _: &AuthSession,
    _: ResourceId,
    _: CapMask,
    _: Option<DeadlineMs>,
    _: &AbortToken,
  ) -> TenantResult<bool> {
    Ok(true)
  }
  async fn resolve_auth(
    &self,
    req: &EngineLoginReq<'_>,
    _: Option<DeadlineMs>,
    _: &AbortToken,
  ) -> TenantResult<Self::Lookup> {
    if req.resolve().principal_name != TEST_USER {
      return Err(TenantErr::InvalidCredential);
    }
    Ok(AuthLookup {
      identity: test_identity(),
      valid_until_us: None,
      credential: anydb_base::AuthCredential::ScramSha256(self.verifier.clone()),
      bypass_rls: false,
      org_cap: 0,
      engine_cap: 0,
      db_cap: 0,
      role_cap: None,
    })
  }
  async fn acquire_conn_lease(
    &self,
    lookup: &Self::Lookup,
    _: Option<DeadlineMs>,
    _: &AbortToken,
  ) -> TenantResult<ConnLease> {
    Ok(ConnLease::new(
      lookup.identity.tenant_id,
      lookup.identity.principal_id,
      EngineId::PG,
      1,
    ))
  }
  async fn release_conn_lease(&self, _: ConnLease) -> TenantResult<()> {
    Ok(())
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

struct NoopListener;

impl NotifyListenerSpi for NoopListener {
  async fn poll(&mut self) -> anydb_pg_server::Result<()> {
    Ok(())
  }
}

impl CancelListenerSpi for NoopListener {
  async fn poll(&mut self) -> anydb_pg_server::Result<()> {
    Ok(())
  }
  fn take_pid_li(&mut self) -> Vec<u32> {
    Vec::new()
  }
  fn take_wire_cancel_li(&mut self) -> Vec<WireCancel> {
    Vec::new()
  }
}

struct NoopHook;

impl ClusterHookSpi for NoopHook {
  type Notify = NoopListener;
  type Cancel = NoopListener;
  async fn notify_listener(&mut self) -> anydb_pg_server::Result<Option<Self::Notify>> {
    Ok(None)
  }
  async fn cancel_listener(&mut self) -> anydb_pg_server::Result<Option<Self::Cancel>> {
    Ok(None)
  }
  async fn forward_cancel(&self, _: u32, _: u32, _: &[u8]) -> anydb_pg_server::Result<()> {
    Ok(())
  }
}

#[derive(Default)]
struct BatchTrace {
  parsed_li: Vec<(String, String, usize)>,
  bound_li: Vec<(usize, usize, usize)>,
  simple_li: Vec<String>,
}

struct MockBatchSession {
  trace: Rc<RefCell<BatchTrace>>,
}

impl SqlSessionSpi for MockBatchSession {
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
    sql: &str,
    _: TimeoutBudget,
    _: &AbortToken,
  ) -> PgResult<Vec<ExecOutput<'s>>> {
    self.trace.borrow_mut().simple_li.push(sql.to_owned());
    Ok(vec![ExecOutput::RowSet(RowBatch {
      col_li: vec![FieldDescription::new("v", SqlType::Text, FormatCode::Text)],
      row_li: vec![Cow::Owned(vec![Some(b"ok".as_slice())])],
      cmd_tag: Cow::Borrowed("SELECT 1"),
      suspended: false,
    })])
  }
  async fn parse(
    &mut self,
    name: &str,
    sql: &str,
    param_oid_li: &[Oid],
    _: TimeoutBudget,
    _: &AbortToken,
  ) -> PgResult<()> {
    self
      .trace
      .borrow_mut()
      .parsed_li
      .push((name.to_owned(), sql.to_owned(), param_oid_li.len()));
    Ok(())
  }
  async fn bind(&mut self, req: BindReq<'_>) -> PgResult<()> {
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
    Ok(vec![FieldDescription::new(
      "id",
      SqlType::Int4,
      FormatCode::Text,
    )])
  }
  async fn execute_portal<'s>(
    &'s mut self,
    _: &str,
    _: u32,
    _: TimeoutBudget,
    _: &AbortToken,
  ) -> PgResult<ExecOutput<'s>> {
    Ok(ExecOutput::RowSet(RowBatch {
      col_li: vec![FieldDescription::new("id", SqlType::Int4, FormatCode::Text)],
      row_li: vec![Cow::Owned(vec![Some(b"42".as_slice())])],
      cmd_tag: Cow::Borrowed("SELECT 1"),
      suspended: false,
    }))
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

struct WireOpen {
  trace: Rc<RefCell<BatchTrace>>,
}

impl SessionOpenSpi for WireOpen {
  type Session = MockBatchSession;
  type Repl = NoopRepl;
  async fn open_session(&self, _: &SessionIdentity, _: bool) -> PgResult<Self::Session> {
    Ok(MockBatchSession {
      trace: Rc::clone(&self.trace),
    })
  }
  async fn open_repl(&self, _: &SessionIdentity) -> PgResult<Self::Repl> {
    Ok(NoopRepl)
  }
}

struct WireClient {
  io: TcpStream,
}

impl WireClient {
  async fn dial(addr: SocketAddr) -> io::Result<Self> {
    Ok(Self {
      io: TcpStream::connect(current_net_core(), addr).await?,
    })
  }

  async fn write(&mut self, raw: &[u8]) -> io::Result<()> {
    self.io.write_all(raw.to_vec()).await.0?;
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

  async fn login(&mut self) -> io::Result<()> {
    let mut body = Vec::new();
    body.extend_from_slice(&(PROTOCOL_VERSION_3 as u32).to_be_bytes());
    body.extend_from_slice(b"user\0alice\0database\0appdb\0\0");
    let len = u32::try_from(body.len() + 4).expect("len");
    let mut pkt = Vec::with_capacity(body.len() + 4);
    pkt.extend_from_slice(&len.to_be_bytes());
    pkt.extend_from_slice(&body);
    self.write(&pkt).await?;

    let mut exchange: Option<ClientExchange> = None;
    loop {
      let raw = self.raw_frame().await?;
      match BeMessage::parse_frame(&raw).map_err(|e| io::Error::other(e.to_string()))? {
        BeMessage::AuthenticationSasl { method_li } => {
          assert!(method_li.contains(&SCRAM_SHA_256));
          let client = ClientExchange::new(TEST_USER, TEST_PASS)
            .map_err(|e| io::Error::other(e.to_string()))?;
          self
            .write(&encode_fe(&FeMessage::SaslInitialResponse(
              SaslInitialResponse {
                mechanism: SCRAM_SHA_256,
                data: Some(client.first().as_bytes()),
              },
            )))
            .await?;
          exchange = Some(client);
        }
        BeMessage::AuthenticationSaslContinue { data } => {
          let text = from_utf8(data).map_err(|e| io::Error::other(e.to_string()))?;
          let final_msg = exchange
            .as_mut()
            .expect("exchange")
            .final_message(text)
            .map_err(|e| io::Error::other(e.to_string()))?;
          self
            .write(&encode_fe(&FeMessage::SaslResponse(SaslResponse {
              data: final_msg.as_bytes(),
            })))
            .await?;
        }
        BeMessage::AuthenticationSaslFinal { data } => {
          let text = from_utf8(data).map_err(|e| io::Error::other(e.to_string()))?;
          exchange
            .as_mut()
            .expect("exchange")
            .verify_server_final(text)
            .map_err(|e| io::Error::other(e.to_string()))?;
        }
        BeMessage::ReadyForQuery { .. } => return Ok(()),
        _ => {}
      }
    }
  }
}

fn encode_fe(msg: &FeMessage<'_>) -> Vec<u8> {
  let mut raw = Vec::new();
  msg.encode(&mut raw).expect("encode fe");
  raw
}

#[hio::test]
async fn serve_wire_batch_zero_copy_parse_bind_and_query_roundtrip() -> io::Result<()> {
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

  let cfg = ServerCfg {
    node_id: 1,
    tls_mode: TlsMode::Allow,
    default_org: Some(TEST_ORG.into()),
    idle_park: false,
    ..ServerCfg::default()
  };
  let server = Server::<MockBatchSession, NoopRepl, MockAuth, NoopHook>::new(
    cfg,
    MockAuth::new(),
    None,
    NoopHook,
  )
  .map_err(|e| io::Error::other(e.to_string()))?;
  let trace = Rc::new(RefCell::new(BatchTrace::default()));
  let stop = Shutdown::new();
  let srv_stop = stop.clone();
  let opener = WireOpen {
    trace: Rc::clone(&trace),
  };
  let srv = spawn_local(async move {
    let _ = server.run(listener, srv_stop, opener).await;
  });

  let mut client = WireClient::dial(addr).await?;
  client.login().await?;

  // Coalesced extended pipeline: Parse (>256B SQL) + Bind (16 params) + Describe + Execute + Sync.
  let long_sql = format!(
    "SELECT id FROM t WHERE pad = '{}' AND a = $1",
    "z".repeat(300)
  );
  let mut batch = encode_fe(&FeMessage::Parse(
    ParseMessage {
      statement: "stmt_p2",
      query: &long_sql,
      param_oid_li: vec![Oid::new(23); 16].into(),
    }
    .into(),
  ));
  let params: Vec<Option<&[u8]>> = vec![Some(b"42"); 16];
  batch.extend_from_slice(&encode_fe(&FeMessage::Bind(
    BindMessage {
      portal: "port_p2",
      statement: "stmt_p2",
      param_format_li: vec![FormatCode::Text; 3].into(),
      param_li: params.into(),
      result_format_li: vec![FormatCode::Text; 3].into(),
    }
    .into(),
  )));
  batch.extend_from_slice(&encode_fe(&FeMessage::Describe(DescribeMessage {
    target: StatementOrPortal::Portal,
    name: "port_p2",
  })));
  batch.extend_from_slice(&encode_fe(&FeMessage::Execute(ExecuteMessage {
    portal: "port_p2",
    max_row: 0,
  })));
  batch.extend_from_slice(&encode_fe(&FeMessage::Sync));
  client.write(&batch).await?;
  for expected_tag in *b"12TDCZ" {
    assert_eq!(client.raw_frame().await?[0], expected_tag);
  }

  // Single-statement Query (>256B SQL) via zero-copy `serve_buffered_query`.
  let single_sql = format!("SELECT '{}' AS payload", "q".repeat(320));
  client
    .write(&encode_fe(&FeMessage::Query { query: &single_sql }))
    .await?;
  for expected_tag in *b"TDCZ" {
    assert_eq!(client.raw_frame().await?[0], expected_tag);
  }

  // Empty Query -> EmptyQueryResponse + ReadyForQuery.
  client
    .write(&encode_fe(&FeMessage::Query { query: "   " }))
    .await?;
  for expected_tag in *b"IZ" {
    assert_eq!(client.raw_frame().await?[0], expected_tag);
  }

  // Multi-statement Query falls back cleanly to `simple_query`.
  client
    .write(&encode_fe(&FeMessage::Query {
      query: "SELECT 1; SELECT 2;",
    }))
    .await?;
  for expected_tag in *b"TDCTDCZ" {
    assert_eq!(client.raw_frame().await?[0], expected_tag);
  }

  client.write(&encode_fe(&FeMessage::Terminate)).await?;
  stop.trigger();
  let _ = srv.await;

  let guard = trace.borrow();
  assert_eq!(
    guard.parsed_li,
    vec![(String::from("stmt_p2"), long_sql, 16)]
  );
  assert_eq!(guard.bound_li, vec![(3, 16, 3)]);
  assert_eq!(
    guard.simple_li,
    vec![
      single_sql,
      String::from("SELECT 1"),
      String::from("SELECT 2")
    ]
  );
  Ok(())
}
