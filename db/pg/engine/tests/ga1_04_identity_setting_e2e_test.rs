//! Real `EmbedSqlSession` + `Server` loopback identity-setting E2E tests (GA1_04).

use core::str::from_utf8;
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
  BeMessage, ClientExchange, FeMessage, FeStartupPacket, ProtocolVersion, SCRAM_DEFAULT_ITERATION,
  SCRAM_SHA_256, SaslInitialResponse, SaslResponse, ServerSecret, StartupParamBuilder,
  TransactionStatus,
};
use anydb_pg_server::{Listener, Server, ServerCfg};
use hio::{current_net_core, spawn_local, tcp::TcpStream};
use hio_conn::TlsMode;
use hio_trait::{AsyncReadRent, AsyncWriteRent};

type TestResult = Result<(), Box<dyn error::Error>>;

const TEST_PASSWORD: &str = "ga1-04-test";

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
      let chunk = data
        .get(off..)
        .ok_or_else(|| io::Error::other("write offset out of range"))?;
      let (res, _) = self.io.write(chunk.to_vec()).await;
      let written = res?;
      if written == 0 {
        return Err(io::Error::new(io::ErrorKind::WriteZero, "zero tcp write"));
      }
      off = off.saturating_add(written);
    }
    Ok(())
  }

  async fn read_exact(&mut self, len: usize) -> io::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
      let want = len.saturating_sub(out.len());
      let (res, buf) = self.io.read(vec![0_u8; want]).await;
      let read = res?;
      if read == 0 {
        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "tcp eof"));
      }
      let part = buf
        .get(..read.min(want))
        .ok_or_else(|| io::Error::other("read length out of range"))?;
      out.extend_from_slice(part);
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
    let body_len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
    if body_len < 4 {
      return Err(io::Error::other("invalid frame length"));
    }
    let body = self.read_exact(body_len - 4).await?;
    let mut raw = head;
    raw.extend_from_slice(&body);
    Ok(raw)
  }

  async fn until_ready(&mut self) -> io::Result<Vec<Vec<u8>>> {
    let mut out = Vec::new();
    loop {
      let raw = self.frame().await?;
      let done = raw.first() == Some(&b'Z');
      out.push(raw);
      if done {
        return Ok(out);
      }
    }
  }

  async fn startup(&mut self, user: &str, db: &str) -> Result<String, Box<dyn error::Error>> {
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
    let mut superuser = None;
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
        BeMessage::ParameterStatus {
          name: "is_superuser",
          value,
        } => {
          superuser = Some(value.to_owned());
        }
        BeMessage::ReadyForQuery { status } => {
          assert!(verified, "expected a verified SCRAM response");
          assert!(auth_ok, "expected AuthenticationOk before ReadyForQuery");
          assert_eq!(status, TransactionStatus::Idle);
          return superuser
            .ok_or_else(|| io::Error::other("missing is_superuser parameter").into());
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
    let errors = error_sqlstate_li(&frames);
    assert!(
      errors.is_empty(),
      "unexpected query error for `{sql}`: {errors:?}"
    );
    Ok(frames)
  }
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

fn data_row_li(frames: &[Vec<u8>]) -> io::Result<Vec<String>> {
  let mut out = Vec::new();
  for raw in frames {
    if raw.first() != Some(&b'D') {
      continue;
    }
    let body = raw
      .get(5..)
      .ok_or_else(|| io::Error::other("short data row"))?;
    let head = body
      .get(..6)
      .ok_or_else(|| io::Error::other("short data row header"))?;
    let len = i32::from_be_bytes([head[2], head[3], head[4], head[5]]);
    let len = usize::try_from(len.max(0)).map_err(|_| io::Error::other("cell length"))?;
    let end = 6_usize
      .checked_add(len)
      .ok_or_else(|| io::Error::other("cell length overflow"))?;
    let cell = body
      .get(6..end)
      .ok_or_else(|| io::Error::other("short data row cell"))?;
    out.push(String::from_utf8_lossy(cell).into_owned());
  }
  Ok(out)
}

fn has_superuser_status(frames: &[Vec<u8>], expected: &str) -> bool {
  param_li(frames)
    .iter()
    .any(|(name, value)| name.as_str() == "is_superuser" && value.as_str() == expected)
}

async fn scalar_query(client: &mut PgWireClient, sql: &str) -> io::Result<String> {
  let frames = client.simple_ok(sql).await?;
  let row_li = data_row_li(&frames)?;
  row_li
    .into_iter()
    .next()
    .ok_or_else(|| io::Error::other(format!("missing scalar row for {sql}")))
}

async fn assert_read_only_writes(client: &mut PgWireClient) -> io::Result<()> {
  for sql in [
    "SET is_superuser = on",
    "SET Is_SuperUser = DEFAULT",
    "RESET Is_SuperUser",
    "SELECT set_config('Is_SuperUser', 'on', false)",
  ] {
    let frames = client.query_until_ready(sql).await?;
    assert_eq!(error_sqlstate_li(&frames), ["55P02"], "{sql}");
  }
  Ok(())
}

#[hio::test]
async fn ga1_04_real_embed_server_identity_setting_e2e() -> TestResult {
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
    ServerSecret::from_password(TEST_PASSWORD.as_bytes(), b"ga1-04", SCRAM_DEFAULT_ITERATION)?;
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

  let mut root = PgWireClient::dial(addr).await?;
  let root_login = root.startup("root", "appdb").await?;
  assert_eq!(root_login, "on");
  assert_eq!(
    scalar_query(&mut root, "SELECT current_setting('Is_SuperUser')").await?,
    "on"
  );
  assert_eq!(scalar_query(&mut root, "SHOW Is_SuperUser").await?, "on");
  assert_read_only_writes(&mut root).await?;

  let create_role = format!(
    "CREATE ROLE reporter LOGIN PASSWORD '{TEST_PASSWORD}' NOSUPERUSER NOCREATEDB NOCREATEROLE"
  );
  root.simple_ok(&create_role).await?;
  root
    .simple_ok("GRANT CONNECT ON DATABASE appdb TO reporter")
    .await?;
  root
    .simple_ok("GRANT USAGE ON SCHEMA public TO reporter")
    .await?;
  root
    .simple_ok(
      "CREATE FUNCTION role_probe() RETURNS text LANGUAGE sql SECURITY DEFINER AS $$ SELECT current_setting('is_superuser') $$",
    )
    .await?;
  root
    .simple_ok("GRANT EXECUTE ON FUNCTION role_probe() TO reporter")
    .await?;

  // Switching the outer role updates the setting and hides the definer
  // identity inside a SECURITY DEFINER routine.
  let frames = root.simple_ok("SET ROLE reporter").await?;
  assert!(has_superuser_status(&frames, "off"));
  assert_eq!(
    scalar_query(&mut root, "SELECT current_setting('is_superuser')").await?,
    "off"
  );
  assert_eq!(
    scalar_query(&mut root, "SELECT current_setting('Is_SuperUser')").await?,
    "off"
  );
  assert_eq!(scalar_query(&mut root, "SHOW is_superuser").await?, "off");
  assert_eq!(scalar_query(&mut root, "SELECT role_probe()").await?, "off");
  assert_read_only_writes(&mut root).await?;

  // SET LOCAL ROLE is transaction-scoped and ROLLBACK restores the outer role.
  let frames = root.simple_ok("RESET ROLE").await?;
  assert!(has_superuser_status(&frames, "on"));
  root.simple_ok("BEGIN").await?;
  let frames = root.simple_ok("SET LOCAL ROLE reporter").await?;
  assert!(has_superuser_status(&frames, "off"));
  assert_eq!(
    scalar_query(&mut root, "SELECT current_setting('is_superuser')").await?,
    "off"
  );
  let frames = root.simple_ok("ROLLBACK").await?;
  assert!(has_superuser_status(&frames, "on"));
  assert_eq!(
    scalar_query(&mut root, "SELECT current_setting('is_superuser')").await?,
    "on"
  );

  // A simple-query batch reports only the final setting after local cleanup.
  let frames = root
    .simple_ok("SELECT set_config('role', 'reporter', true); SHOW is_superuser")
    .await?;
  assert!(error_sqlstate_li(&frames).is_empty());
  assert_eq!(data_row_li(&frames)?, ["reporter", "off"]);
  assert!(
    !param_li(&frames)
      .iter()
      .any(|(name, _)| name.as_str() == "is_superuser"),
    "transaction-local role must not emit ParameterStatus before batch cleanup"
  );
  assert_eq!(
    scalar_query(&mut root, "SELECT current_setting('is_superuser')").await?,
    "on"
  );

  // A session-level set_config reports the new outer role once.
  let frames = root
    .simple_ok("SELECT set_config('role', 'reporter', false)")
    .await?;
  let changes = param_li(&frames)
    .iter()
    .filter(|(name, value)| name.as_str() == "is_superuser" && value.as_str() == "off")
    .count();
  assert_eq!(changes, 1);
  assert_eq!(
    scalar_query(&mut root, "SELECT current_setting('is_superuser')").await?,
    "off"
  );
  let frames = root.simple_ok("RESET ROLE").await?;
  assert!(has_superuser_status(&frames, "on"));

  // Transaction-local statement_timeout is restored before the next batch.
  root.simple_ok("SET statement_timeout = '30000'").await?;
  root
    .simple_ok("SELECT set_config('statement_timeout', '60000', true); SELECT 1")
    .await?;
  assert_eq!(
    scalar_query(&mut root, "SHOW statement_timeout").await?,
    "30000"
  );

  // Reconnect and parallel sessions derive the setting independently.
  let mut reporter = PgWireClient::dial(addr).await?;
  let reporter_login = reporter.startup("reporter", "appdb").await?;
  assert_eq!(reporter_login, "off");
  assert_eq!(
    scalar_query(&mut reporter, "SELECT current_setting('is_superuser')").await?,
    "off"
  );
  assert_eq!(
    scalar_query(&mut reporter, "SHOW is_superuser").await?,
    "off"
  );
  assert_read_only_writes(&mut reporter).await?;

  let mut root_second = PgWireClient::dial(addr).await?;
  let root_second_login = root_second.startup("root", "appdb").await?;
  assert_eq!(root_second_login, "on");
  let frames = root.simple_ok("SET ROLE reporter").await?;
  assert!(has_superuser_status(&frames, "off"));
  assert_eq!(
    scalar_query(&mut root_second, "SELECT current_setting('is_superuser')").await?,
    "on",
    "parallel session must keep its own outer role"
  );
  assert_eq!(
    scalar_query(&mut reporter, "SELECT current_setting('is_superuser')").await?,
    "off"
  );
  let frames = root.simple_ok("RESET ROLE").await?;
  assert!(has_superuser_status(&frames, "on"));
  assert_eq!(
    scalar_query(&mut reporter, "SELECT current_setting('is_superuser')").await?,
    "off"
  );

  root.send(&FeMessage::Terminate).await?;
  reporter.send(&FeMessage::Terminate).await?;
  root_second.send(&FeMessage::Terminate).await?;
  stop.trigger();
  let _ = srv.await;
  instance.shutdown().await?;
  Ok(())
}
