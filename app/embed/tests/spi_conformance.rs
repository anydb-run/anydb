//! Contract conformance suite for `app/embed`'s `anydb_spi_proto` and `anydb_spi_net` bridge.

#![cfg(feature = "pg")]

use std::{
  cell::Cell,
  collections::VecDeque,
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
  str::from_utf8,
  time::Duration,
};

use anydb::{PgProtocolServer, module_desc, open_protocol_server, server_module_set};
use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_mock_net::conformance::check_protocol_server_spi;
use anydb_mock_proto::conformance::check_server_module_set;
use anydb_net::{
  CoreHook, CoreServer, Error as NetError, NetListener, NetTcpStream, NetUdsStream, Shutdown,
};
use anydb_pg_engine::{AnyDbConfig, EngineCtx, PgModule, PgOrgAuth, cdc_feed::BackgroundCdcFeed};
use anydb_pg_net::NetCfg;
use anydb_pg_proto::{
  BeMessage, ClientExchange, FeMessage, SaslInitialResponse, SaslResponse, ServerSecret,
  TransactionStatus,
};
use anydb_pg_server::ServerCfg;
use anydb_spi_net::{ProtocolServerSpi, RawConn as SpiRawConn};
use anydb_spi_proto::{ServerModule, ServerModuleSet};
use anydb_spi_tenant::{EngineAuthSpi, EngineLoginReq};
use anydb_spi_type::EngineId;
use anydb_tenant::TenantPlane;
use hio::{current_net_core, net::NetCore, spawn_local, tcp::TcpStream};
use hio_buf::{ReadRentExt, WriteRentExt};
use hio_conn::{CoreCfg, ListenerCfg, NetListener as HioNetListener, RawConn as HioRawConn};
use hio_exec::timeout;
use hio_sync::AbortSource;
use hio_trait::IoError;

const IO_TIMEOUT: Duration = Duration::from_secs(2);

type BeFrame = (u8, Vec<u8>);

struct SampleFrames {
  desc: Vec<u8>,
  row: Vec<u8>,
  ready: Vec<u8>,
}

fn startup_packet() -> Vec<u8> {
  let mut body = Vec::new();
  body.extend_from_slice(&196_608_u32.to_be_bytes());
  body.extend_from_slice(b"user\0postgres\0database\0postgres\0\0");
  let len = u32::try_from(body.len() + 4).expect("startup length");
  let mut pkt = len.to_be_bytes().to_vec();
  pkt.extend_from_slice(&body);
  pkt
}

async fn send_fe(stream: &mut TcpStream, msg: &FeMessage<'_>) -> Result<(), Box<str>> {
  let mut raw = Vec::new();
  msg
    .encode(&mut raw)
    .map_err(|err| Box::<str>::from(format!("encode fe message failed: {err}")))?;
  let (res, _) = stream.write_all(raw).await;
  res.map_err(|err| Box::<str>::from(format!("write fe message failed: {err}")))
}

async fn read_be_frame(stream: &mut TcpStream) -> Result<(u8, Vec<u8>), Box<str>> {
  let (res, head) = stream.read_exact(vec![0_u8; 5]).await;
  res.map_err(|err| Box::<str>::from(format!("read frame header failed: {err}")))?;
  let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
  let body_len = len
    .checked_sub(4)
    .ok_or_else(|| Box::<str>::from(format!("invalid backend frame length {len}")))?;
  let (res, body) = stream.read_exact(vec![0_u8; body_len]).await;
  res.map_err(|err| Box::<str>::from(format!("read frame body failed: {err}")))?;
  Ok((head[0], body))
}

async fn read_be_frame_chunked(stream: &mut TcpStream) -> Result<(u8, Vec<u8>), Box<str>> {
  timeout(IO_TIMEOUT, read_be_frame(stream))
    .await
    .map_err(|_| Box::<str>::from("timed out reading backend frame"))?
}

fn decode_next_frame_from_buf(buf: &mut Vec<u8>) -> Result<Option<BeFrame>, Box<str>> {
  if buf.len() < 5 {
    return Ok(None);
  }
  let len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
  let body_len = len
    .checked_sub(4)
    .ok_or_else(|| Box::<str>::from(format!("invalid backend frame length {len}")))?;
  let total = 1usize
    .checked_add(len)
    .ok_or_else(|| Box::<str>::from("backend frame length overflow"))?;
  if buf.len() < total {
    return Ok(None);
  }
  let tag = buf[0];
  let body = buf[5..5 + body_len].to_vec();
  buf.drain(..total);
  Ok(Some((tag, body)))
}

struct ChunkFrameStream {
  chunks: VecDeque<Vec<u8>>,
  pending: Vec<u8>,
}

impl ChunkFrameStream {
  fn new(chunks: Vec<Vec<u8>>) -> Self {
    Self {
      chunks: chunks.into_iter().collect(),
      pending: Vec::new(),
    }
  }

  fn next_frame(&mut self) -> Result<BeFrame, Box<str>> {
    loop {
      if let Some(frame) = decode_next_frame_from_buf(&mut self.pending)? {
        return Ok(frame);
      }
      let Some(chunk) = self.chunks.pop_front() else {
        return Err(Box::from(if self.pending.is_empty() {
          "unexpected EOF before ReadyForQuery"
        } else {
          "truncated backend frame"
        }));
      };
      self.pending.extend_from_slice(&chunk);
    }
  }
}

fn verify_row_description(body: &[u8]) -> Result<i16, Box<str>> {
  if body.len() < 2 {
    return Err(Box::from("truncated RowDescription"));
  }
  Ok(i16::from_be_bytes([body[0], body[1]]))
}

fn verify_single_int_row(body: &[u8], expected: &[u8]) -> Result<(), Box<str>> {
  if body.len() < 6 {
    return Err(Box::from("truncated DataRow"));
  }
  let col_cnt = i16::from_be_bytes([body[0], body[1]]);
  if col_cnt != 1 {
    return Err(Box::from(format!(
      "expected 1 DataRow column, got {col_cnt}"
    )));
  }
  let val_len = i32::from_be_bytes([body[2], body[3], body[4], body[5]]);
  if val_len < 0 {
    return Err(Box::from("unexpected NULL DataRow value"));
  }
  let val_len = usize::try_from(val_len).map_err(|_| Box::<str>::from("invalid DataRow length"))?;
  let end = 6usize
    .checked_add(val_len)
    .ok_or_else(|| Box::<str>::from("DataRow length overflow"))?;
  if body.len() != end {
    return Err(Box::from(format!(
      "DataRow trailing/missing bytes: expected {end}, got {}",
      body.len()
    )));
  }
  let val = &body[6..end];
  if val != expected {
    return Err(Box::from(format!(
      "expected DataRow value {:?}, got {:?}",
      String::from_utf8_lossy(expected),
      String::from_utf8_lossy(val)
    )));
  }
  Ok(())
}

fn verify_command_complete(body: &[u8], expected: &str) -> Result<(), Box<str>> {
  let tag = body.strip_suffix(&[0]).unwrap_or(body);
  let text = from_utf8(tag).map_err(|err| Box::<str>::from(err.to_string()))?;
  if text != expected {
    return Err(Box::from(format!(
      "expected CommandComplete {expected:?}, got {text:?}"
    )));
  }
  Ok(())
}

fn verify_ready_idle(body: &[u8], phase: &str) -> Result<(), Box<str>> {
  if body != b"I" {
    return Err(Box::from(format!(
      "expected ReadyForQuery('I') at {phase}, got {body:?}"
    )));
  }
  Ok(())
}

async fn setup_real_pg_server() -> Result<
  (
    Rc<EngineCtx<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>>>,
    PgOrgAuth<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>>,
    PgProtocolServer<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>, BackgroundCdcFeed>,
  ),
  Box<str>,
> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = cluster
    .register_keyspace(&cfg.shared.keyspace)
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  let store = cluster.scoped(keyspace.clone());
  let plane =
    Rc::new(TenantPlane::new(store.clone()).map_err(|err| Box::<str>::from(err.to_string()))?);
  let engine = Rc::new(
    EngineCtx::from_backend_with_keyspace_and_plane(store, keyspace, plane, &cfg)
      .map_err(|err| Box::<str>::from(err.to_string()))?,
  );
  let (org, db, mut role) = engine
    .seed("demo", "postgres", "postgres", TimeoutCeiling::default())
    .await
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  let secret = ServerSecret::from_password(b"secret", b"anydb-salt", 4096)
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  role.scram_verifier = Some(secret.encode().into_bytes());
  engine
    .alter_role(&role)
    .await
    .map_err(|err| Box::<str>::from(err.to_string()))?;

  // Verify the fixture seeded org, db, and login role and resolves via `PgOrgAuth`.
  assert_eq!(org.name, "demo");
  assert_eq!(db.name, "postgres");
  assert!(role.can_login);
  let auth = PgOrgAuth::new(Rc::clone(&engine), Some("demo"));
  let req = EngineLoginReq {
    engine_id: EngineId::PG,
    principal_name: "postgres",
    database_name: "postgres",
    tenant_hint: None,
    sni_host: None,
    is_tls: false,
    default_tenant: Some("demo"),
  };
  let abort = AbortSource::new().token();
  let lookup = auth
    .resolve_auth(&req, None, &abort)
    .await
    .map_err(|err| Box::<str>::from(format!("fixture auth precheck failed: {err}")))?;
  if lookup.scram_verifier().is_none() {
    return Err(Box::from(
      "fixture role missing scram verifier after alter_role",
    ));
  }

  let server_cfg = ServerCfg {
    default_org: Some("demo".into()),
    idle_park_delay: Duration::from_millis(5),
    ..ServerCfg::default()
  };
  let handler =
    open_protocol_server::<ScopedMemKvStore, TenantPlane<ScopedMemKvStore>, BackgroundCdcFeed>(
      Rc::clone(&engine),
      Some("demo"),
      server_cfg,
      NetCfg::default(),
    )
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  Ok((engine, auth, handler))
}

async fn authenticate_pg_client(client: &mut TcpStream, password: &str) -> Result<(), Box<str>> {
  let (res, _) = timeout(IO_TIMEOUT, client.write_all(startup_packet()))
    .await
    .map_err(|_| Box::<str>::from("write startup timed out"))?;
  res.map_err(|err| Box::<str>::from(format!("write startup failed: {err}")))?;

  let mut exchange: Option<ClientExchange> = None;
  loop {
    let (tag, body) = read_be_frame_chunked(client).await?;
    match tag {
      b'R' => {
        if body.len() < 4 {
          return Err(Box::from("truncated authentication frame"));
        }
        let code = i32::from_be_bytes([body[0], body[1], body[2], body[3]]);
        match code {
          10 => {
            let scram = ClientExchange::new("postgres", password)
              .map_err(|err| Box::<str>::from(err.to_string()))?;
            let first = scram.first();
            send_fe(
              client,
              &FeMessage::SaslInitialResponse(SaslInitialResponse {
                mechanism: "SCRAM-SHA-256",
                data: Some(first.as_bytes()),
              }),
            )
            .await?;
            exchange = Some(scram);
          }
          11 => {
            let text = from_utf8(&body[4..]).map_err(|err| Box::<str>::from(err.to_string()))?;
            let scram = exchange
              .as_mut()
              .ok_or_else(|| Box::<str>::from("missing SCRAM exchange"))?;
            let final_msg = scram
              .final_message(text)
              .map_err(|err| Box::<str>::from(err.to_string()))?;
            send_fe(
              client,
              &FeMessage::SaslResponse(SaslResponse {
                data: final_msg.as_bytes(),
              }),
            )
            .await?;
          }
          12 => {
            let text = from_utf8(&body[4..]).map_err(|err| Box::<str>::from(err.to_string()))?;
            exchange
              .as_mut()
              .ok_or_else(|| Box::<str>::from("missing SCRAM exchange"))?
              .verify_server_final(text)
              .map_err(|err| Box::<str>::from(err.to_string()))?;
          }
          0 => {}
          other => return Err(Box::from(format!("unexpected auth code {other}"))),
        }
      }
      b'E' => {
        return Err(Box::from(format!(
          "server error during startup: {}",
          String::from_utf8_lossy(&body)
        )));
      }
      b'Z' => {
        verify_ready_idle(&body, "startup")?;
        break;
      }
      b'S' | b'K' => {}
      other => {
        return Err(Box::from(format!(
          "unexpected backend frame {other:?} during startup"
        )));
      }
    }
  }
  Ok(())
}

async fn run_pg_client_roundtrip(core: NetCore, addr: SocketAddr) -> Result<(), Box<str>> {
  let mut client = timeout(IO_TIMEOUT, TcpStream::connect(core, addr))
    .await
    .map_err(|_| Box::<str>::from("client connect timed out"))?
    .map_err(|err| Box::<str>::from(format!("client connect failed: {err}")))?;

  authenticate_pg_client(&mut client, "secret").await?;

  send_fe(&mut client, &FeMessage::Query { query: "SELECT 1" }).await?;
  let mut row_cnt = 0usize;
  let mut saw_desc = false;
  let mut saw_complete = false;
  loop {
    let (tag, body) = read_be_frame_chunked(&mut client).await?;
    match tag {
      b'T' => {
        let cols = verify_row_description(&body)?;
        if cols != 1 {
          return Err(Box::from(format!("expected 1 result column, got {cols}")));
        }
        saw_desc = true;
      }
      b'D' => {
        row_cnt += 1;
        if row_cnt > 1 {
          return Err(Box::from("SELECT 1 produced unexpected extra DataRow"));
        }
        verify_single_int_row(&body, b"1")?;
      }
      b'C' => {
        verify_command_complete(&body, "SELECT 1")?;
        saw_complete = true;
      }
      b'E' => {
        return Err(Box::from(format!(
          "server error on SELECT 1: {}",
          String::from_utf8_lossy(&body)
        )));
      }
      b'Z' => {
        verify_ready_idle(&body, "post-query")?;
        break;
      }
      other => {
        return Err(Box::from(format!(
          "unexpected backend frame {other:?} in SELECT 1 response"
        )));
      }
    }
  }
  if !saw_desc {
    return Err(Box::from("SELECT 1 missing RowDescription"));
  }
  if row_cnt != 1 {
    return Err(Box::from("SELECT 1 produced no DataRow"));
  }
  if !saw_complete {
    return Err(Box::from("SELECT 1 missing CommandComplete"));
  }

  send_fe(&mut client, &FeMessage::Terminate).await?;
  Ok(())
}

fn verify_chunked_select_one_response(chunks: Vec<Vec<u8>>) -> Result<(), Box<str>> {
  let mut stream = ChunkFrameStream::new(chunks);
  let (tag, body) = stream.next_frame()?;
  if tag != b'Z' {
    return Err(Box::from(format!(
      "expected startup ReadyForQuery, got {tag:?}"
    )));
  }
  verify_ready_idle(&body, "startup")?;

  let mut saw_desc = false;
  let mut row_cnt = 0usize;
  let mut saw_complete = false;
  loop {
    let (tag, body) = stream.next_frame()?;
    match tag {
      b'T' => {
        if verify_row_description(&body)? != 1 {
          return Err(Box::from("expected 1 column in RowDescription"));
        }
        saw_desc = true;
      }
      b'D' => {
        row_cnt += 1;
        if row_cnt > 1 {
          return Err(Box::from("SELECT 1 produced unexpected extra DataRow"));
        }
        verify_single_int_row(&body, b"1")?;
      }
      b'C' => {
        verify_command_complete(&body, "SELECT 1")?;
        saw_complete = true;
      }
      b'Z' => {
        verify_ready_idle(&body, "post-query")?;
        break;
      }
      other => return Err(Box::from(format!("unexpected frame tag {other:?}"))),
    }
  }
  if !saw_desc {
    return Err(Box::from("SELECT 1 missing RowDescription"));
  }
  if row_cnt != 1 {
    return Err(Box::from("SELECT 1 missing DataRow"));
  }
  if !saw_complete {
    return Err(Box::from("SELECT 1 missing CommandComplete"));
  }
  Ok(())
}

#[test]
fn pg_server_module_set_passes_proto_conformance() {
  let set = server_module_set();
  let expected_schemas = PgModule.static_schema_li().len();
  assert_eq!(expected_schemas, 1);
  check_server_module_set(&set, EngineId::PG, EngineId::VALKEY, 1)
    .expect("pg server module set conformance");
  check_server_module_set(&set, EngineId::PG, EngineId::S3, 1)
    .expect("pg server module set excludes s3");

  let desc_li = set.desc_li();
  let expected = module_desc::<PgModule>();
  assert_eq!(desc_li.len(), 1);
  assert_eq!(desc_li[0].engine, EngineId::PG);
  assert_eq!(desc_li[0].name, expected.keyspace_suffix);
  assert_eq!(desc_li[0].conf_key, "pg");
  assert_eq!(desc_li[0].default_port, expected.default_port);
  assert_eq!(PgModule.desc(), desc_li[0]);
}

#[hio::test]
async fn pg_protocol_server_spi_executes_check_and_listener_smoke() -> Result<(), Box<str>> {
  let core = current_net_core();
  let listener = HioNetListener::bind_tcp(
    core.clone(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(|err| Box::<str>::from(err.to_string()))?;
  let addr = listener
    .tcp_addr()
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  let (engine, auth, server) = setup_real_pg_server().await?;

  let client_task = spawn_local(run_pg_client_roundtrip(core.clone(), addr));
  let accepted = timeout(Duration::from_secs(2), listener.accept_raw())
    .await
    .map_err(|_| Box::<str>::from("accept timed out"))?
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  let raw = match accepted {
    HioRawConn::Tcp(stream, peer) => SpiRawConn::Tcp(NetTcpStream::new(stream), peer),
    HioRawConn::Uds(stream) => SpiRawConn::Uds(NetUdsStream::new(stream)),
  };

  check_protocol_server_spi(&server, raw, async move {
    client_task
      .await
      .map_err(|err| Box::<str>::from(err.to_string()))?
  })
  .await?;
  assert_eq!(auth.active_lease_cnt(), 0);
  let _ = engine;

  // Also smoke test live `CoreServer` + `GateHook` listener serving `SELECT 1`.
  struct GateState {
    active: Cell<usize>,
    draining: Cell<bool>,
  }
  struct GateHook {
    gate: Rc<GateState>,
    stop: Shutdown,
  }
  impl<H: ProtocolServerSpi> CoreHook<H> for GateHook {
    fn conn_accept(&self, _id: u64) -> anydb_net::Result<()> {
      if self.gate.draining.get() {
        return Err(NetError::Io(IoError::from(io::Error::new(
          io::ErrorKind::BrokenPipe,
          "gate draining",
        ))));
      }
      self.gate.active.set(self.gate.active.get() + 1);
      Ok(())
    }
    fn conn_started(&self, _id: u64, _conn: &mut H::Conn) {}
    async fn conn_closed(&self, _id: u64) {
      let cur = self.gate.active.get();
      assert!(cur > 0);
      self.gate.active.set(cur - 1);
    }
    fn shutdown_started(&self) {
      self.gate.draining.set(true);
      self.stop.trigger();
    }
  }

  let net_listener = NetListener::bind_tcp(
    core.clone(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(|err| Box::<str>::from(err.to_string()))?;
  let srv_addr = net_listener
    .tcp_addr()
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  let stop = Shutdown::new();
  let gate = Rc::new(GateState {
    active: Cell::new(0),
    draining: Cell::new(false),
  });
  let hook = GateHook {
    gate: Rc::clone(&gate),
    stop: stop.clone(),
  };
  let drv = CoreServer::build(net_listener, server, hook, CoreCfg::default(), stop.clone())
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  let srv_task = spawn_local(async move { drv.run().await });

  let client_res = run_pg_client_roundtrip(core.clone(), srv_addr).await;
  if let Err(client_err) = client_res {
    stop.trigger();
    let srv_diag = match timeout(Duration::from_secs(2), srv_task).await {
      Ok(Ok(Ok(()))) => String::from("ok"),
      Ok(Ok(Err(err))) => format!("server run err: {err}"),
      Ok(Err(err)) => format!("server task panic/join err: {err}"),
      Err(_) => String::from("server shutdown timed out"),
    };
    return Err(Box::from(format!(
      "client failed: {client_err}; server state: {srv_diag}"
    )));
  }

  // Wrong password must fail at startup (`28P01`) without entering query phase.
  let mut bad_client = timeout(IO_TIMEOUT, TcpStream::connect(core, srv_addr))
    .await
    .map_err(|_| Box::<str>::from("rejected client connect timed out"))?
    .map_err(|err| Box::<str>::from(format!("rejected client connect failed: {err}")))?;
  let auth_err = authenticate_pg_client(&mut bad_client, "wrong-password")
    .await
    .expect_err("wrong password must be rejected");
  assert!(
    auth_err.contains("28P01"),
    "expected 28P01 auth failure, got: {auth_err}"
  );
  drop(bad_client);

  for _ in 0..200 {
    if gate.active.get() == 0 {
      break;
    }
    hio_exec::sleep(Duration::from_millis(5)).await;
  }
  assert_eq!(gate.active.get(), 0);
  assert_eq!(auth.active_lease_cnt(), 0);
  stop.trigger();
  timeout(Duration::from_secs(2), srv_task)
    .await
    .map_err(|_| Box::<str>::from("listener shutdown timed out"))?
    .map_err(|err| Box::<str>::from(err.to_string()))?
    .map_err(|err| Box::<str>::from(err.to_string()))?;
  Ok(())
}

fn encode_be_msgs(msg_li: &[BeMessage<'_>]) -> Vec<u8> {
  let mut buf = Vec::new();
  for msg in msg_li {
    msg.encode(&mut buf).expect("encode BeMessage");
  }
  buf
}

fn sample_row_desc_and_data(val: &[u8]) -> SampleFrames {
  let mut desc = Vec::new();
  desc.extend_from_slice(&1_i16.to_be_bytes());
  desc.extend_from_slice(b"?column?\0");
  desc.extend_from_slice(&0_u32.to_be_bytes());
  desc.extend_from_slice(&0_i16.to_be_bytes());
  desc.extend_from_slice(&23_u32.to_be_bytes());
  desc.extend_from_slice(&4_i16.to_be_bytes());
  desc.extend_from_slice(&(-1_i32).to_be_bytes());
  desc.extend_from_slice(&0_i16.to_be_bytes());
  let mut row = Vec::new();
  row.extend_from_slice(&1_i16.to_be_bytes());
  row.extend_from_slice(&(val.len() as i32).to_be_bytes());
  row.extend_from_slice(val);
  let ready = encode_be_msgs(&[BeMessage::ReadyForQuery {
    status: TransactionStatus::Idle,
  }]);
  SampleFrames { desc, row, ready }
}

fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
  let len = u32::try_from(body.len() + 4).expect("frame len");
  let mut out = Vec::with_capacity(5 + body.len());
  out.push(tag);
  out.extend_from_slice(&len.to_be_bytes());
  out.extend_from_slice(body);
  out
}

#[test]
fn select_one_frame_verifier_handles_splits_coalescing_and_negative_cases() {
  let SampleFrames {
    desc,
    row: row1,
    ready,
  } = sample_row_desc_and_data(b"1");
  let row2 = sample_row_desc_and_data(b"2").row;
  let complete = encode_be_msgs(&[BeMessage::CommandComplete { tag: "SELECT 1" }]);
  let full = [
    ready.clone(),
    frame(b'T', &desc),
    frame(b'D', &row1),
    complete.clone(),
    ready.clone(),
  ]
  .concat();

  // Coalesced in a single buffer passes.
  verify_chunked_select_one_response(vec![full.clone()]).expect("coalesced frames must pass");

  // Split at every single byte boundary passes.
  for split in 1..full.len() {
    let (a, b) = full.split_at(split);
    verify_chunked_select_one_response(vec![a.to_vec(), b.to_vec()])
      .unwrap_or_else(|err| panic!("split at byte {split} failed: {err}"));
  }
  // 1-byte micro-chunks pass.
  let one_byte_chunks: Vec<Vec<u8>> = full.iter().map(|b| vec![*b]).collect();
  verify_chunked_select_one_response(one_byte_chunks).expect("1-byte splits must pass");

  // Negative 1: extra DataRow.
  let extra_row = [
    ready.clone(),
    frame(b'T', &desc),
    frame(b'D', &row1),
    frame(b'D', &row1),
    complete.clone(),
    ready.clone(),
  ]
  .concat();
  let err =
    verify_chunked_select_one_response(vec![extra_row]).expect_err("extra DataRow must fail");
  assert!(
    err.contains("extra DataRow"),
    "unexpected extra DataRow error: {err}"
  );

  // Negative 2: wrong column value.
  let wrong_val = [
    ready.clone(),
    frame(b'T', &desc),
    frame(b'D', &row2),
    complete.clone(),
    ready.clone(),
  ]
  .concat();
  let err =
    verify_chunked_select_one_response(vec![wrong_val]).expect_err("wrong DataRow value must fail");
  assert!(
    err.contains("expected DataRow value"),
    "unexpected wrong value error: {err}"
  );

  // Negative 3: missing CommandComplete.
  let missing_complete = [
    ready.clone(),
    frame(b'T', &desc),
    frame(b'D', &row1),
    ready.clone(),
  ]
  .concat();
  let err = verify_chunked_select_one_response(vec![missing_complete])
    .expect_err("missing CommandComplete must fail");
  assert!(
    err.contains("missing CommandComplete"),
    "unexpected missing CommandComplete error: {err}"
  );

  // Negative 4: truncated frame.
  let truncated = full[..full.len() - 3].to_vec();
  let err =
    verify_chunked_select_one_response(vec![truncated]).expect_err("truncated frame must fail");
  assert!(
    err.contains("truncated backend frame"),
    "unexpected truncated frame error: {err}"
  );
}
