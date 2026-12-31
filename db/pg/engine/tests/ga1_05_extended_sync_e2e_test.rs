//! Real `EmbedSqlSession` + `Server` loopback extended-query pipeline `Sync` E2E tests (GA1_05).

use core::{str::from_utf8, time::Duration};
use std::{
  error, io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_base::{TimeoutCeiling, Tso};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_mock_tenant::MockTenantPlane;
use anydb_net::Shutdown;
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbConfig, EngineCtx, KvOpener, PgOrgAuth, cdc_feed::BackgroundCdcFeed,
  cluster::EmbedClusterHook,
};
use anydb_pg_proto::{
  BeMessage, BindMessage, ClientExchange, ExecuteMessage, FeMessage, FeStartupPacket, ParseMessage,
  ProtocolVersion, SCRAM_DEFAULT_ITERATION, SCRAM_SHA_256, SaslInitialResponse, SaslResponse,
  ServerSecret, StartupParamBuilder, TransactionStatus,
};
use anydb_pg_server::{Listener, Server, ServerCfg};
use hio::{current_net_core, spawn_local, tcp::TcpStream};
use hio_conn::TlsMode;
use hio_exec::sleep;
use hio_trait::{AsyncReadRent, AsyncWriteRent};

#[path = "support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;
const TEST_PASSWORD: &str = "ga1-05-test";

struct PgWireClient {
  io: TcpStream,
}

impl PgWireClient {
  async fn dial(addr: SocketAddr) -> io::Result<Self> {
    Ok(Self {
      io: TcpStream::connect(current_net_core(), addr).await?,
    })
  }

  async fn write_all(&mut self, data: &[u8]) -> io::Result<()> {
    let mut off = 0_usize;
    while off < data.len() {
      let (res, _) = self.io.write(data[off..].to_vec()).await;
      let n = res?;
      if n == 0 {
        return Err(io::Error::new(io::ErrorKind::WriteZero, "zero tcp write"));
      }
      off += n;
    }
    Ok(())
  }

  async fn read_exact(&mut self, len: usize) -> io::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
      let (res, buf) = self.io.read(vec![0_u8; len - out.len()]).await;
      let n = res?;
      if n == 0 {
        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "tcp eof"));
      }
      out.extend_from_slice(&buf[..n]);
    }
    Ok(out)
  }

  async fn send(&mut self, msg: &FeMessage<'_>) -> io::Result<()> {
    let mut raw = Vec::new();
    msg
      .encode(&mut raw)
      .map_err(|err| io::Error::other(err.to_string()))?;
    self.write_all(&raw).await
  }

  async fn frame(&mut self) -> io::Result<Vec<u8>> {
    let head = self.read_exact(5).await?;
    let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
    let body = self.read_exact(len - 4).await?;
    let mut raw = head;
    raw.extend_from_slice(&body);
    Ok(raw)
  }

  async fn until_ready(&mut self) -> io::Result<Vec<Vec<u8>>> {
    let mut out = Vec::new();
    loop {
      let raw = self.frame().await?;
      let done = raw[0] == b'Z';
      out.push(raw);
      if done {
        return Ok(out);
      }
    }
  }

  async fn startup(&mut self, user: &str, db: &str) -> TestResult {
    let mut param = StartupParamBuilder::new();
    param.insert("user", user)?;
    param.insert("database", db)?;
    let mut pkt = Vec::new();
    FeStartupPacket::StartupMessage {
      version: ProtocolVersion::new(3, 0),
      param: param.as_param(),
    }
    .encode(&mut pkt)?;
    self.write_all(&pkt).await?;

    let mut client = ClientExchange::new(user, TEST_PASSWORD)?;
    let mut verified = false;
    let mut auth_ok = false;
    loop {
      let raw = self.frame().await?;
      match BeMessage::parse_frame(&raw)? {
        BeMessage::AuthenticationSasl { method_li } => {
          assert!(method_li.contains(&SCRAM_SHA_256));
          self
            .send(&FeMessage::SaslInitialResponse(SaslInitialResponse {
              mechanism: SCRAM_SHA_256,
              data: Some(client.first().as_bytes()),
            }))
            .await?;
        }
        BeMessage::AuthenticationSaslContinue { data } => {
          let response = client.final_message(from_utf8(data)?)?;
          self
            .send(&FeMessage::SaslResponse(SaslResponse {
              data: response.as_bytes(),
            }))
            .await?;
        }
        BeMessage::AuthenticationSaslFinal { data } => {
          client.verify_server_final(from_utf8(data)?)?;
          verified = true;
        }
        BeMessage::AuthenticationOk => auth_ok = true,
        BeMessage::ReadyForQuery { status } => {
          assert!(verified, "expected a verified SCRAM response");
          assert!(auth_ok, "expected AuthenticationOk before ReadyForQuery");
          assert_eq!(status, TransactionStatus::Idle);
          return Ok(());
        }
        BeMessage::ErrorResponse(diag) => {
          return Err(
            format!(
              "login rejected: {} {}",
              diag.sqlstate.as_str(),
              diag.message
            )
            .into(),
          );
        }
        _ => {}
      }
    }
  }

  async fn query_until_ready(&mut self, sql: &str) -> io::Result<Vec<Vec<u8>>> {
    self.send(&FeMessage::Query { query: sql }).await?;
    self.until_ready().await
  }

  async fn simple_ok(&mut self, sql: &str) -> io::Result<Vec<Vec<u8>>> {
    let frames = self.query_until_ready(sql).await?;
    assert!(
      error_sqlstate_li(&frames).is_empty(),
      "unexpected query error for `{sql}`: {:?}",
      error_sqlstate_li(&frames)
    );
    Ok(frames)
  }
}

fn fe_bytes(msg: &FeMessage<'_>) -> Vec<u8> {
  let mut raw = Vec::new();
  msg.encode(&mut raw).expect("encode fe");
  raw
}

fn pipe_exec(stmt: &str, portal: &str, sql: &str) -> Vec<u8> {
  let mut out = fe_bytes(&FeMessage::Parse(
    ParseMessage {
      statement: stmt,
      query: sql,
      param_oid_li: Vec::new().into(),
    }
    .into(),
  ));
  out.extend_from_slice(&fe_bytes(&FeMessage::Bind(
    BindMessage {
      portal,
      statement: stmt,
      param_format_li: Vec::new().into(),
      param_li: Vec::new().into(),
      result_format_li: Vec::new().into(),
    }
    .into(),
  )));
  out.extend_from_slice(&fe_bytes(&FeMessage::Execute(ExecuteMessage {
    portal,
    max_row: 0,
  })));
  out
}

fn tx_status(raw: &[u8]) -> u8 {
  assert_eq!(raw[0], b'Z');
  raw[5]
}

fn param_li(frames: &[Vec<u8>]) -> Vec<(String, String)> {
  frames
    .iter()
    .filter_map(|raw| match BeMessage::parse_frame(raw).ok()? {
      BeMessage::ParameterStatus { name, value } => Some((name.to_owned(), value.to_owned())),
      _ => None,
    })
    .collect()
}

fn error_sqlstate_li(frames: &[Vec<u8>]) -> Vec<String> {
  frames
    .iter()
    .filter_map(|raw| match BeMessage::parse_frame(raw).ok()? {
      BeMessage::ErrorResponse(diag) => Some(diag.sqlstate.as_str().to_owned()),
      _ => None,
    })
    .collect()
}

fn data_row_li(frames: &[Vec<u8>]) -> Vec<String> {
  frames
    .iter()
    .filter(|raw| raw[0] == b'D')
    .map(|raw| {
      let body = &raw[5..];
      let len = i32::from_be_bytes([body[2], body[3], body[4], body[5]]) as usize;
      from_utf8(&body[6..6 + len]).expect("utf8 cell").to_owned()
    })
    .collect()
}

async fn check_show(
  client: &mut PgWireClient,
  tag: &str,
  expected_ms: &str,
  expected_app: &str,
  ready: u8,
) -> io::Result<()> {
  let sync = fe_bytes(&FeMessage::Sync);
  for (k, exp) in [
    ("statement_timeout", expected_ms),
    ("application_name", expected_app),
  ] {
    let mut pkt = pipe_exec(
      &format!("{tag}_{k}"),
      &format!("{tag}_{k}"),
      &format!("SHOW {k}"),
    );
    pkt.extend_from_slice(&sync);
    client.write_all(&pkt).await?;
    let frames = client.until_ready().await?;
    assert!(error_sqlstate_li(&frames).is_empty());
    assert_eq!(data_row_li(&frames), [exp]);
    assert_eq!(tx_status(frames.last().expect("ready")), ready);
  }
  Ok(())
}

async fn scalar_query(client: &mut PgWireClient, sql: &str) -> io::Result<String> {
  let frames = client.simple_ok(sql).await?;
  Ok(data_row_li(&frames).into_iter().next().expect("scalar row"))
}

#[hio::test]
async fn ga1_05_real_embed_server_extended_sync_e2e() -> TestResult {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = cluster.register_keyspace(&cfg.shared.keyspace)?;
  let store = cluster.scoped(keyspace.clone());
  let plane = MockTenantPlane::new();
  let engine_ctx =
    EngineCtx::from_backend_with_keyspace_and_plane(store, keyspace, Rc::new(plane), &cfg)?;
  let instance = AnyDbBuilder::new(cfg)
    .build_with_engine::<_, _, BackgroundCdcFeed>(engine_ctx, Tso::ZERO)
    .await?;
  let engine = instance.engine_handle();
  let (_, _, mut role) = engine
    .seed("acme", "appdb", "root", TimeoutCeiling::default())
    .await?;
  let secret =
    ServerSecret::from_password(TEST_PASSWORD.as_bytes(), b"ga1-05", SCRAM_DEFAULT_ITERATION)?;
  role.scram_verifier = Some(secret.encode().into_bytes());
  engine.alter_role(&role).await?;

  let listener = Listener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    Default::default(),
  )
  .map_err(|err| io::Error::other(err.to_string()))?;
  let addr = listener
    .tcp_addr()
    .map_err(|err| io::Error::other(err.to_string()))?;
  let stop = Shutdown::new();
  let srv_cfg = ServerCfg {
    node_id: 1,
    tls_mode: TlsMode::Allow,
    default_org: Some("acme".into()),
    idle_park: false,
    ..ServerCfg::default()
  };
  let server = Server::new(
    srv_cfg,
    PgOrgAuth::new(Rc::clone(&engine), Some("acme")),
    None,
    EmbedClusterHook::<ScopedMemKvStore, MockTenantPlane, BackgroundCdcFeed>::with_feed(Rc::clone(
      &engine,
    )),
  )?;
  let opener =
    KvOpener::<ScopedMemKvStore, MockTenantPlane, BackgroundCdcFeed>::new(Rc::clone(&engine));
  let srv_stop = stop.clone();
  let srv = spawn_local(async move {
    let _ = server.run(listener, srv_stop, opener).await;
  });

  let sync = fe_bytes(&FeMessage::Sync);
  let mut client = PgWireClient::dial(addr).await?;
  client.startup("root", "appdb").await?;
  client
    .simple_ok("CREATE TABLE t_ga105 (id INT PRIMARY KEY, v TEXT)")
    .await?;

  // Baseline non-default GUCs verify exact restoration rather than zero-clear only.
  client.simple_ok("SET statement_timeout = '30000'").await?;
  let app_set = client.simple_ok("SET application_name = 'base'").await?;
  assert_eq!(
    param_li(&app_set),
    [(String::from("application_name"), String::from("base"))]
  );
  check_show(&mut client, "b0", "30000", "base", b'I').await?;

  // 1) Implicit pipeline commit: local timeout & application_name apply inside pipeline,
  // defer ParameterStatus during open batch, and restore baseline on Sync.
  let mut b1 = pipe_exec(
    "s1",
    "p1",
    "SELECT set_config('statement_timeout', '60000', true)",
  );
  b1.extend_from_slice(&pipe_exec(
    "s2",
    "p2",
    "SELECT set_config('application_name', 'pipe', true)",
  ));
  b1.extend_from_slice(&pipe_exec("s3", "p3", "SHOW statement_timeout"));
  b1.extend_from_slice(&pipe_exec("s4", "p4", "SHOW application_name"));
  b1.extend_from_slice(&pipe_exec(
    "s5",
    "p5",
    "INSERT INTO t_ga105 (id, v) VALUES (1, 'ok')",
  ));
  b1.extend_from_slice(&sync);
  client.write_all(&b1).await?;
  let f1 = client.until_ready().await?;
  assert!(error_sqlstate_li(&f1).is_empty());
  assert_eq!(tx_status(f1.last().expect("ready")), b'I');
  assert!(param_li(&f1).is_empty(), "transient local param leaked");
  assert_eq!(data_row_li(&f1), ["60000", "pipe", "60000", "pipe"]);
  check_show(&mut client, "a1", "30000", "base", b'I').await?;
  assert_eq!(
    scalar_query(&mut client, "SELECT v FROM t_ga105 WHERE id = 1").await?,
    "ok"
  );

  // 2) Implicit pipeline error after DML & local GUC: Sync rolls back and restores baseline.
  let mut b2 = pipe_exec(
    "e1",
    "ep1",
    "SELECT set_config('statement_timeout', '60000', true)",
  );
  b2.extend_from_slice(&pipe_exec(
    "e2",
    "ep2",
    "SELECT set_config('application_name', 'err_pipe', true)",
  ));
  b2.extend_from_slice(&pipe_exec(
    "e3",
    "ep3",
    "INSERT INTO t_ga105 (id, v) VALUES (2, 'rolled_back')",
  ));
  b2.extend_from_slice(&pipe_exec("e4", "ep4", "SELECT * FROM missing_ga105_tbl"));
  b2.extend_from_slice(&sync);
  client.write_all(&b2).await?;
  let f2 = client.until_ready().await?;
  assert_eq!(error_sqlstate_li(&f2), ["42P01"]);
  assert_eq!(tx_status(f2.last().expect("ready")), b'I');
  assert!(param_li(&f2).is_empty());
  check_show(&mut client, "a2", "30000", "base", b'I').await?;
  assert_eq!(
    scalar_query(&mut client, "SELECT COUNT(*) FROM t_ga105 WHERE id = 2").await?,
    "0"
  );

  // 3) Tight local statement_timeout really enforces deadline inside pipeline,
  // then Sync restores 30000ms budget so subsequent sleep succeeds.
  let mut b3 = pipe_exec(
    "to1",
    "top1",
    "SELECT set_config('statement_timeout', '35', true)",
  );
  b3.extend_from_slice(&pipe_exec(
    "to2",
    "top2",
    "SELECT set_config('application_name', 'short_pipe', true)",
  ));
  b3.extend_from_slice(&pipe_exec("to3", "top3", "SELECT pg_sleep(0.25)"));
  b3.extend_from_slice(&sync);
  client.write_all(&b3).await?;
  let f3 = client.until_ready().await?;
  assert_eq!(error_sqlstate_li(&f3), ["57014"]);
  assert_eq!(tx_status(f3.last().expect("ready")), b'I');
  assert!(param_li(&f3).is_empty());
  check_show(&mut client, "a3", "30000", "base", b'I').await?;
  let mut post_sleep = pipe_exec("ps1", "psp1", "SELECT pg_sleep(0.08)");
  post_sleep.extend_from_slice(&sync);
  client.write_all(&post_sleep).await?;
  let fps = client.until_ready().await?;
  assert!(error_sqlstate_li(&fps).is_empty());
  assert_eq!(tx_status(fps.last().expect("ready")), b'I');

  // 4) Extended COPY FROM STDIN error (CopyFail and invalid CopyData) + Sync restores baseline.
  for (sub, use_bad_data) in [("cf", false), ("cd", true)] {
    let mut bc = pipe_exec(
      &format!("{sub}1"),
      &format!("{sub}p1"),
      "SELECT set_config('statement_timeout', '60000', true)",
    );
    bc.extend_from_slice(&pipe_exec(
      &format!("{sub}2"),
      &format!("{sub}p2"),
      "SELECT set_config('application_name', 'copy_pipe', true)",
    ));
    bc.extend_from_slice(&pipe_exec(
      &format!("{sub}3"),
      &format!("{sub}p3"),
      "COPY t_ga105 FROM STDIN",
    ));
    client.write_all(&bc).await?;
    for tag in *b"12DC12DC12G" {
      let frame = client.frame().await?;
      assert_eq!(frame[0], tag, "expected COPY setup frame {tag}");
    }
    let mut end_copy = if use_bad_data {
      let mut raw = fe_bytes(&FeMessage::CopyData(b"not_an_int\tbroken\n"));
      raw.extend_from_slice(&fe_bytes(&FeMessage::CopyDone));
      raw
    } else {
      fe_bytes(&FeMessage::CopyFail {
        message: "abort extended copy",
      })
    };
    end_copy.extend_from_slice(&sync);
    client.write_all(&end_copy).await?;
    let fc = client.until_ready().await?;
    assert!(!error_sqlstate_li(&fc).is_empty());
    assert_eq!(tx_status(fc.last().expect("ready")), b'I');
    assert!(param_li(&fc).is_empty());
    check_show(&mut client, sub, "30000", "base", b'I').await?;
  }
  assert_eq!(
    scalar_query(&mut client, "SELECT COUNT(*) FROM t_ga105").await?,
    "1"
  );

  // 5) Explicit BEGIN preserves local timeout & ParameterStatus across Sync until ROLLBACK.
  let fbeg = client.simple_ok("BEGIN").await?;
  assert_eq!(tx_status(fbeg.last().expect("ready")), b'T');
  let mut b5 = pipe_exec(
    "t1",
    "tp1",
    "SELECT set_config('statement_timeout', '60000', true)",
  );
  b5.extend_from_slice(&pipe_exec(
    "t2",
    "tp2",
    "SELECT set_config('application_name', 'tx', true)",
  ));
  b5.extend_from_slice(&pipe_exec(
    "t3",
    "tp3",
    "INSERT INTO t_ga105 (id, v) VALUES (99, 'explicit_rb')",
  ));
  b5.extend_from_slice(&sync);
  client.write_all(&b5).await?;
  let f5 = client.until_ready().await?;
  assert!(error_sqlstate_li(&f5).is_empty());
  assert_eq!(tx_status(f5.last().expect("ready")), b'T');
  assert_eq!(
    param_li(&f5),
    [(String::from("application_name"), String::from("tx"))]
  );
  check_show(&mut client, "t5", "60000", "tx", b'T').await?;

  let frb = client.simple_ok("ROLLBACK").await?;
  assert_eq!(tx_status(frb.last().expect("ready")), b'I');
  assert_eq!(
    param_li(&frb),
    [(String::from("application_name"), String::from("base"))]
  );
  check_show(&mut client, "a5", "30000", "base", b'I').await?;
  assert_eq!(
    scalar_query(&mut client, "SELECT COUNT(*) FROM t_ga105 WHERE id = 99").await?,
    "0"
  );

  // 6) Abrupt disconnect mid-BEGIN and mid-open-pipeline releases locks, rolls back, and
  // leaves fresh connections at clean defaults.
  client.simple_ok("BEGIN").await?;
  client
    .simple_ok("SET LOCAL statement_timeout = '60000'")
    .await?;
  client
    .simple_ok("SET LOCAL application_name = 'orphan'")
    .await?;
  client
    .simple_ok("INSERT INTO t_ga105 (id, v) VALUES (100, 'orphan')")
    .await?;

  let mut client2 = PgWireClient::dial(addr).await?;
  client2.startup("root", "appdb").await?;
  let b6 = pipe_exec(
    "d1",
    "dp1",
    "SELECT set_config('application_name', 'dangle', true)",
  );
  client2.write_all(&b6).await?;
  for tag in *b"12DC" {
    assert_eq!(client2.frame().await?[0], tag);
  }
  drop(client);
  drop(client2);

  let mut client3 = PgWireClient::dial(addr).await?;
  client3.startup("root", "appdb").await?;
  check_show(&mut client3, "c3", "0", "", b'I').await?;
  let mut inserted = false;
  for _ in 0..50 {
    let frames = client3
      .query_until_ready("INSERT INTO t_ga105 (id, v) VALUES (100, 'clean')")
      .await?;
    if error_sqlstate_li(&frames).is_empty() {
      inserted = true;
      break;
    }
    sleep(Duration::from_millis(10)).await;
  }
  assert!(inserted, "disconnect cleanup must release row lock");
  assert_eq!(
    scalar_query(&mut client3, "SELECT v FROM t_ga105 WHERE id = 100").await?,
    "clean"
  );

  client3.send(&FeMessage::Terminate).await?;
  stop.trigger();
  let _ = srv.await;
  instance.shutdown().await?;
  Ok(())
}
