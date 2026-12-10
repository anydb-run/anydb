#![cfg(all(feature = "mock", feature = "pg"))]
use core::{cell::Cell, fmt::Debug, net::SocketAddr, str::from_utf8, time::Duration};
use std::{error, rc::Rc, thread::Builder};

use anydb::{
  AnyDbConfig, EmbedReplBackend, EmbedSqlSession, EngineCtx, PgTenantAuth,
  cluster::EmbedClusterHook,
};
use anydb_base::{DatabaseId, EngineKind, NodeId, TenantId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{AdvisoryKind, AdvisoryLockId, NodeLease, advisory_lock_key, node_lease_key};
use anydb_cli::{
  cfg::SslMode,
  wire::{ClientCfg, PgClient},
};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq, RawConn};
use anydb_net::{ListenerCfg, NetListener, Shutdown, TlsMode};
use anydb_pg_net::{Endpoint, Listener, NetCfg, PgStream, StreamCfg, dial};
use anydb_pg_proto::{
  BeMessage, ClientExchange, FeMessage, FeStartupPacket, ProtocolVersion, SCRAM_SHA_256,
  SaslInitialResponse, SaslResponse, ServerSecret, StartupParamBuilder,
};
use anydb_pg_repl::PgReplService;
use anydb_pg_server::{Server, ServerCfg};
use anydb_srv::{
  admin::{MetricsSnapshot, route_with_health},
  server::TikvOpener,
};
use anydb_tenant::{ConnLeaseScope, ConnLeaseSlice, conn_lease_key, worker_node_id};
use hio::{
  Either, Runtime,
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  net::current_net_core,
  select, spawn_local,
  sync::AbortSource,
  tcp::TcpStream,
  time::{sleep, timeout},
};

type TestResult = Result<(), Box<dyn error::Error>>;
const TENANT: &str = "ha_tenant";
const DATABASE: &str = "ha_db";
const ROLE: &str = "ha_role";
const PASSWORD: &str = "ha-secret";
const CHANNEL: &str = "ha_chan";
const STACK: usize = 32 * 1024 * 1024;
const NODE_A: u32 = 10;
const NODE_B: u32 = 11;
const SLOW_QUERY: &str = "SELECT pg_sleep(2)";
const SHORT_SLEEP: &str = "SELECT pg_sleep(0.3)";

fn on_test_stack<F>(body: F) -> TestResult
where
  F: FnOnce() -> Result<(), String> + Send + 'static,
{
  Builder::new()
    .stack_size(STACK)
    .spawn(body)?
    .join()
    .map_err(|_| String::from("test thread panicked"))??;
  Ok(())
}

fn err_str(err: impl Debug) -> String {
  format!("{err:?}")
}
struct Peer {
  engine: Rc<EngineCtx>,
  addr: SocketAddr,
  admin: SocketAddr,
  stop: Shutdown,
  admin_stop: Shutdown,
  ready: Rc<Cell<bool>>,
}
struct HaCluster {
  a: Peer,
  b: Peer,
  tenant_id: TenantId,
  db_id: DatabaseId,
}

async fn start_cluster() -> Result<HaCluster, String> {
  let cfg = AnyDbConfig::default();
  let mut node_a = EngineCtx::new_mock(&cfg).map_err(err_str)?;
  node_a.node_id = NODE_A;
  node_a.set_core_id(0);
  let engine_a = Rc::new(node_a);
  let (tenant, db, mut role) = engine_a
    .seed(TENANT, DATABASE, ROLE, TimeoutCeiling::default())
    .await
    .map_err(err_str)?;
  let verifier = ServerSecret::from_password(PASSWORD.as_bytes(), b"ha-salt", 4096)
    .map_err(err_str)?
    .encode()
    .into_bytes();
  role.set_scram_verifier(Some(verifier));
  engine_a.alter_role(&role).await.map_err(err_str)?;
  let mut node_b = engine_a.clone_mock_node(&cfg).map_err(err_str)?;
  node_b.node_id = NODE_B;
  node_b.set_core_id(0);
  let engine_b = Rc::new(node_b);
  engine_b.mark_db_stale(tenant.tenant_id, db.db_id, 0, None);
  engine_b
    .ensure_db_loaded(tenant.tenant_id, db.db_id, TimeoutBudget::empty())
    .await
    .map_err(err_str)?;
  let a = start_peer(Rc::clone(&engine_a), NODE_A).await?;
  let b = start_peer(Rc::clone(&engine_b), NODE_B).await?;
  Ok(HaCluster {
    a,
    b,
    tenant_id: tenant.tenant_id,
    db_id: db.db_id,
  })
}
async fn start_peer(engine: Rc<EngineCtx>, node_id: u32) -> Result<Peer, String> {
  let server_cfg = ServerCfg {
    node_id,
    tls_mode: TlsMode::Disabled,
    ..ServerCfg::default()
  };
  let net_cfg = server_cfg.listener_cfg(NetCfg::default());
  let listener = Listener::bind_tcp(current_net_core(), "127.0.0.1:0", net_cfg).map_err(err_str)?;
  let addr = listener.tcp_addr().map_err(err_str)?;
  let stop = Shutdown::new();
  let auth = PgTenantAuth::new(Rc::clone(&engine), 0, Some(TENANT)).map_err(err_str)?;
  let server = Server::<EmbedSqlSession, PgReplService<EmbedReplBackend>, PgTenantAuth>::new(
    server_cfg, auth, None,
  )
  .map_err(err_str)?
  .with_cluster_hook(EmbedClusterHook::new(Rc::clone(&engine)));
  let opener = TikvOpener::new(Rc::clone(&engine));
  let server_stop = stop.clone();
  spawn_local(async move {
    let _ = server.run(listener, server_stop, opener).await;
  });
  let admin_listener =
    NetListener::bind_tcp(current_net_core(), "127.0.0.1:0", ListenerCfg::default())
      .map_err(err_str)?;
  let admin = admin_listener.tcp_addr().map_err(err_str)?;
  let ready = Rc::new(Cell::new(true));
  let admin_stop = Shutdown::new();
  spawn_admin(admin_listener, Rc::clone(&ready), admin_stop.clone());
  Ok(Peer {
    engine,
    addr,
    admin,
    stop,
    admin_stop,
    ready,
  })
}
fn spawn_admin(listener: NetListener, ready: Rc<Cell<bool>>, stop: Shutdown) {
  spawn_local(async move {
    loop {
      match select(listener.accept_raw(), stop.wait()).await {
        Either::Left(Ok(RawConn::Tcp(mut stream, _))) => {
          let ready = Rc::clone(&ready);
          spawn_local(async move {
            let mut head = Vec::new();
            loop {
              let (res, chunk) = stream.read(vec![0_u8; 1024]).await;
              let Ok(n) = res else {
                return;
              };
              if n == 0 {
                break;
              }
              head.extend_from_slice(&chunk[..n]);
              if head.windows(4).any(|window| window == b"\r\n\r\n") || head.len() > 8 * 1024 {
                break;
              }
            }
            let text = String::from_utf8_lossy(&head);
            let path = text.split_whitespace().nth(1).unwrap_or("/");
            let response = route_with_health(path, &MetricsSnapshot::default(), ready.get());
            let (res, _) = stream.write_all(response.encode()).await;
            if res.is_ok() {
              let _ = stream.flush().await;
            }
          });
        }
        Either::Left(Ok(RawConn::Uds(_))) => {}
        Either::Left(Err(_)) | Either::Right(()) => break,
      }
    }
  });
}

async fn http_get(addr: SocketAddr, path: &str) -> Result<String, String> {
  let mut stream = TcpStream::connect(current_net_core(), addr)
    .await
    .map_err(err_str)?;
  let request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
  let (res, _) = stream.write_all(request.into_bytes()).await;
  res.map_err(err_str)?;
  stream.flush().await.map_err(err_str)?;
  let mut body = Vec::new();
  loop {
    let (res, chunk) = stream.read(vec![0_u8; 2048]).await;
    let n = res.map_err(err_str)?;
    if n == 0 {
      break;
    }
    body.extend_from_slice(&chunk[..n]);
    if body.len() > 1 << 20 {
      break;
    }
  }
  String::from_utf8(body).map_err(err_str)
}

async fn connect(peer: &Peer) -> Result<PgClient, String> {
  let cfg = ClientCfg {
    host: String::from("127.0.0.1"),
    port: peer.addr.port(),
    user: String::from(ROLE),
    password: String::from(PASSWORD),
    database: Some(String::from(DATABASE)),
    tenant: Some(String::from(TENANT)),
    keyspace: None,
    application_name: String::from("ha-peer"),
    ssl: SslMode::Disable,
  };
  PgClient::connect(&cfg).await.map_err(err_str)
}

async fn exec(client: &mut PgClient, sql: &str) -> Result<(), String> {
  client.execute(sql).await.map_err(err_str)?;
  Ok(())
}

async fn scalar(client: &mut PgClient, sql: &str) -> Result<String, String> {
  let set = client.query(sql).await.map_err(err_str)?;
  Ok(
    set
      .row_li
      .first()
      .and_then(|row| row.first())
      .and_then(|cell| cell.as_deref())
      .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned()),
  )
}
struct Wire {
  stream: PgStream<anydb_net::IoStream>,
  pid: i32,
  secret: Vec<u8>,
}

impl Wire {
  async fn connect(peer: &Peer) -> Result<Self, String> {
    let mut stream = dial(
      Endpoint::Tcp {
        host: "127.0.0.1",
        port: peer.addr.port(),
      },
      StreamCfg::default(),
    )
    .await
    .map_err(err_str)?;
    let mut builder = StartupParamBuilder::new();
    builder.insert("user", ROLE).map_err(err_str)?;
    builder.insert("database", DATABASE).map_err(err_str)?;
    builder.insert("tenant", TENANT).map_err(err_str)?;
    builder
      .insert("application_name", "ha-wire")
      .map_err(err_str)?;
    let startup = FeStartupPacket::StartupMessage {
      version: ProtocolVersion::new(3, 0),
      param: builder.as_param(),
    };
    let mut out = Vec::new();
    startup.encode(&mut out).map_err(err_str)?;
    let (res, _) = stream.io_mut().write_all(out).await;
    res.map_err(err_str)?;
    let mut exchange: Option<ClientExchange> = None;
    let mut authenticated = false;
    let mut pid = 0_i32;
    let mut secret = Vec::new();
    loop {
      let mut outgoing = None;
      {
        let Some(frame) = stream.read_frame().await.map_err(err_str)? else {
          return Err(String::from("server closed during authentication"));
        };
        if frame.tag == b'Z' {
          break;
        }
        let message = BeMessage::parse_body(frame.tag, frame.body).map_err(err_str)?;
        match message {
          BeMessage::AuthenticationOk => authenticated = true,
          BeMessage::AuthenticationSasl { method_li } => {
            if !method_li.contains(&SCRAM_SHA_256) {
              return Err(String::from("server offered no SCRAM-SHA-256"));
            }
            let client = ClientExchange::new(ROLE, PASSWORD).map_err(err_str)?;
            let first = client.first();
            outgoing = Some(encode(FeMessage::SaslInitialResponse(
              SaslInitialResponse {
                mechanism: SCRAM_SHA_256,
                data: Some(first.as_bytes()),
              },
            ))?);
            exchange = Some(client);
          }
          BeMessage::AuthenticationSaslContinue { data } => {
            let text = from_utf8(data).map_err(err_str)?;
            let client = exchange
              .as_mut()
              .ok_or_else(|| String::from("unexpected SASL continuation"))?;
            let final_message = client.final_message(text).map_err(err_str)?;
            outgoing = Some(encode(FeMessage::SaslResponse(SaslResponse {
              data: final_message.as_bytes(),
            }))?);
          }
          BeMessage::AuthenticationSaslFinal { data } => {
            let text = from_utf8(data).map_err(err_str)?;
            exchange
              .as_mut()
              .ok_or_else(|| String::from("unexpected SASL completion"))?
              .verify_server_final(text)
              .map_err(err_str)?;
          }
          BeMessage::BackendKeyData {
            process_id,
            secret: raw,
          } => {
            pid = process_id;
            secret = raw.to_vec();
          }
          BeMessage::ErrorResponse(err) => {
            return Err(format!("{} ({})", err.message, err.sqlstate));
          }
          _ => {}
        }
      }
      if let Some(body) = outgoing {
        stream
          .write_frame(body[0], &body[5..])
          .await
          .map_err(err_str)?;
        stream.flush().await.map_err(err_str)?;
      }
    }
    if !authenticated {
      return Err(String::from("authentication did not complete"));
    }
    Ok(Self {
      stream,
      pid,
      secret,
    })
  }
  async fn query(&mut self, sql: &str) -> Result<(), String> {
    let body = encode(FeMessage::Query { query: sql })?;
    self
      .stream
      .write_frame(body[0], &body[5..])
      .await
      .map_err(err_str)?;
    self.stream.flush().await.map_err(err_str)?;
    let mut failure = None;
    loop {
      let Some(frame) = self.stream.read_frame().await.map_err(err_str)? else {
        return Err(String::from("server closed during query"));
      };
      if frame.tag == b'Z' {
        break;
      }
      if frame.tag == b'E'
        && let BeMessage::ErrorResponse(err) =
          BeMessage::parse_body(frame.tag, frame.body).map_err(err_str)?
      {
        failure = Some(format!("{} ({})", err.message, err.sqlstate));
      }
    }
    failure.map_or(Ok(()), Err)
  }
  async fn notification(&mut self) -> Result<(String, String), String> {
    loop {
      let Some(frame) = self.stream.read_frame().await.map_err(err_str)? else {
        return Err(String::from("server closed before the notice"));
      };
      if frame.tag == b'A'
        && let BeMessage::NotificationResponse {
          channel, payload, ..
        } = BeMessage::parse_body(frame.tag, frame.body).map_err(err_str)?
      {
        return Ok((channel.to_owned(), payload.to_owned()));
      }
    }
  }
}

fn encode(message: FeMessage<'_>) -> Result<Vec<u8>, String> {
  let mut out = Vec::new();
  message.encode(&mut out).map_err(err_str)?;
  Ok(out)
}
async fn send_cancel(peer: &Peer, pid: i32, secret: &[u8]) -> Result<(), String> {
  let mut stream = dial(
    Endpoint::Tcp {
      host: "127.0.0.1",
      port: peer.addr.port(),
    },
    StreamCfg::default(),
  )
  .await
  .map_err(err_str)?;
  let packet = FeStartupPacket::CancelRequest {
    process_id: pid,
    secret,
  };
  let mut out = Vec::new();
  packet.encode(&mut out).map_err(err_str)?;
  let (res, _) = stream.io_mut().write_all(out).await;
  res.map_err(err_str)?;
  Ok(())
}

async fn expire_node_lease(engine: &EngineCtx, node_id: u32) -> Result<(), String> {
  let id = NodeId::new(u64::from(node_id)).ok_or_else(|| String::from("bad node id"))?;
  let current = engine
    .catalog
    .get_node_lease(id.get(), TimeoutBudget::empty())
    .await
    .map_err(err_str)?
    .ok_or_else(|| String::from("node lease missing"))?;
  let expired = NodeLease {
    expire_ts_ms: 1,
    ..current
  };
  engine
    .catalog
    .put_raw(
      &node_lease_key(id.get()),
      &expired.encode(),
      TimeoutBudget::empty(),
    )
    .await
    .map_err(err_str)
}
async fn expire_conn_slice(
  engine: &EngineCtx,
  tenant_id: TenantId,
  db_id: DatabaseId,
  node_id: u32,
) -> Result<(), String> {
  let node = worker_node_id(node_id, 0).ok_or_else(|| String::from("bad worker id"))?;
  let scope_li = [
    ConnLeaseScope::Tenant { tenant_id },
    ConnLeaseScope::Engine {
      tenant_id,
      engine: EngineKind::Pg,
    },
    ConnLeaseScope::Database {
      tenant_id,
      engine: EngineKind::Pg,
      db_id,
    },
  ];
  for scope in scope_li {
    let key = conn_lease_key(scope, node);
    let Some(raw) = engine
      .catalog
      .get_raw(&key, TimeoutBudget::empty())
      .await
      .map_err(err_str)?
    else {
      continue;
    };
    let mut slice = ConnLeaseSlice::decode(&raw).map_err(err_str)?;
    slice.expires_at_ms = 1;
    engine
      .catalog
      .put_raw(
        &key,
        &slice.encode().map_err(err_str)?,
        TimeoutBudget::empty(),
      )
      .await
      .map_err(err_str)?;
  }
  Ok(())
}
async fn try_conn_lease(engine: Rc<EngineCtx>) -> Result<Result<(), String>, String> {
  let auth = PgTenantAuth::new(engine, 1, Some(TENANT)).map_err(err_str)?;
  auth.plane().set_disconnect_grace_ms(0);
  let req = EngineLoginReq {
    engine: EngineKind::Pg,
    role_name: ROLE,
    database_name: DATABASE,
    tenant_hint: Some(TENANT),
    sni_host: None,
    is_tls: false,
    default_tenant: Some(TENANT),
  };
  let abort = AbortSource::new();
  let lookup = auth
    .resolve_auth(&req, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(err_str)?;
  match auth
    .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &abort.token())
    .await
  {
    Ok(lease) => {
      auth.release_conn_lease(lease).await.map_err(err_str)?;
      Ok(Ok(()))
    }
    Err(err) => Ok(Err(err_str(err))),
  }
}

#[test]
fn peer_nodes_read_write_and_notify_over_zero_poll_cdc() -> TestResult {
  on_test_stack(|| {
    let runtime = Runtime::new().map_err(|err| err.to_string())?;
    runtime.block_on(Box::pin(async {
      let cluster = start_cluster().await?;
      let mut client_a = connect(&cluster.a).await?;
      let mut client_b = connect(&cluster.b).await?;
      assert_eq!(
        scalar(&mut client_a, "SELECT pg_is_in_recovery()").await?,
        "f"
      );
      assert_eq!(
        scalar(&mut client_b, "SHOW transaction_read_only").await?,
        "off"
      );
      exec(
        &mut client_a,
        "CREATE TABLE ha_rows (id int8 PRIMARY KEY, label text)",
      )
      .await?;
      cluster
        .b
        .engine
        .mark_db_stale(cluster.tenant_id, cluster.db_id, 0, None);
      cluster
        .b
        .engine
        .ensure_db_loaded(cluster.tenant_id, cluster.db_id, TimeoutBudget::empty())
        .await
        .map_err(err_str)?;
      exec(
        &mut client_a,
        "INSERT INTO ha_rows (id, label) VALUES (1, 'from-a')",
      )
      .await?;
      assert_eq!(
        scalar(&mut client_b, "SELECT label FROM ha_rows WHERE id = 1").await?,
        "from-a"
      );
      exec(
        &mut client_b,
        "INSERT INTO ha_rows (id, label) VALUES (2, 'from-b')",
      )
      .await?;
      assert_eq!(
        scalar(&mut client_a, "SELECT count(*) FROM ha_rows").await?,
        "2"
      );
      // A notice published on peer A wakes the listener parked on peer B.
      let mut listener = Wire::connect(&cluster.b).await?;
      listener.query(&format!("LISTEN {CHANNEL}")).await?;
      exec(&mut client_a, &format!("NOTIFY {CHANNEL}, 'cross-node'")).await?;
      let (channel, payload) = timeout(Duration::from_secs(5), listener.notification())
        .await
        .map_err(|_| String::from("cross-node NOTIFY timed out"))??;
      assert_eq!(channel, CHANNEL);
      assert_eq!(payload, "cross-node");
      client_a.close().await;
      client_b.close().await;
      cluster.a.stop.trigger();
      cluster.b.stop.trigger();
      cluster.a.admin_stop.trigger();
      cluster.b.admin_stop.trigger();
      Ok::<(), String>(())
    }))
  })
}

#[test]
fn cross_node_wire_cancel_verifies_secret_and_sheds_floods() -> TestResult {
  on_test_stack(|| {
    let runtime = Runtime::new().map_err(|err| err.to_string())?;
    runtime.block_on(Box::pin(async {
      let cluster = start_cluster().await?;
      let mut client_a = connect(&cluster.a).await?;
      exec(
        &mut client_a,
        "CREATE TABLE cancel_rows (id int8 PRIMARY KEY, label text)",
      )
      .await?;
      let mut slow = Wire::connect(&cluster.a).await?;
      let pid = slow.pid;
      let secret = slow.secret.clone();
      let (query, cancel) = hio::join(slow.query(SLOW_QUERY), async {
        sleep(Duration::from_millis(50)).await;
        send_cancel(&cluster.b, pid, &secret).await
      })
      .await;
      cancel?;
      let failure = query.expect_err("the valid cross-node cancel must abort");
      assert!(failure.contains("57014"), "expected 57014, got {failure}");
      let mut slow = Wire::connect(&cluster.a).await?;
      let pid = slow.pid;
      let (query, cancel) = hio::join(slow.query(SHORT_SLEEP), async {
        sleep(Duration::from_millis(20)).await;
        send_cancel(&cluster.b, pid, b"nope").await
      })
      .await;
      cancel?;
      assert!(
        query.is_ok(),
        "a forged wire secret must never abort a session: {query:?}"
      );
      // Exhaust the per-source window, then prove a valid cancel is shed.
      for _ in 0..48 {
        send_cancel(&cluster.b, pid, &secret).await?;
      }
      let mut slow = Wire::connect(&cluster.a).await?;
      let pid = slow.pid;
      let (query, cancel) = hio::join(slow.query(SHORT_SLEEP), async {
        sleep(Duration::from_millis(20)).await;
        send_cancel(&cluster.b, pid, &secret).await
      })
      .await;
      cancel?;
      assert!(
        query.is_ok(),
        "the rate-limited cancel must not reach the owner: {query:?}"
      );
      client_a.close().await;
      cluster.a.stop.trigger();
      cluster.b.stop.trigger();
      cluster.a.admin_stop.trigger();
      cluster.b.admin_stop.trigger();
      Ok::<(), String>(())
    }))
  })
}

#[test]
fn node_failure_expires_leases_and_peer_takes_over() -> TestResult {
  on_test_stack(|| {
    let runtime = Runtime::new().map_err(|err| err.to_string())?;
    runtime.block_on(Box::pin(async {
      let cluster = start_cluster().await?;
      let (tenant, db, _) = cluster
        .a
        .engine
        .seed(TENANT, DATABASE, ROLE, TimeoutCeiling::default())
        .await
        .map_err(err_str)?;
      let mut tenant = tenant;
      // Peer A and peer B each hold one slot; a third core must be denied
      // until A's node lease expires.
      tenant.max_conn = 2;
      cluster
        .a
        .engine
        .update_tenant(&tenant)
        .await
        .map_err(err_str)?;
      cluster
        .a
        .engine
        .publish_node_lease(TimeoutBudget::empty())
        .await
        .map_err(err_str)?;
      let mut client_a = connect(&cluster.a).await?;
      exec(&mut client_a, "SELECT pg_advisory_lock(42)").await?;
      let lock_id = AdvisoryLockId::new(AdvisoryKind::Big, 42);
      let held = cluster
        .a
        .engine
        .catalog
        .get_advisory_lock(
          tenant.tenant_id.get(),
          db.db_id.get(),
          lock_id,
          TimeoutBudget::empty(),
        )
        .await
        .map_err(err_str)?
        .ok_or_else(|| String::from("advisory lock was not persisted"))?;
      let mut client_b = connect(&cluster.b).await?;
      assert_eq!(
        scalar(&mut client_b, "SELECT pg_try_advisory_lock(42)").await?,
        "f"
      );
      assert!(
        try_conn_lease(Rc::clone(&cluster.b.engine)).await?.is_err(),
        "both live peers must hold every connection slot"
      );
      cluster.a.stop.trigger();
      sleep(Duration::from_millis(50)).await;
      expire_node_lease(&cluster.a.engine, NODE_A).await?;
      expire_conn_slice(&cluster.a.engine, tenant.tenant_id, db.db_id, NODE_A).await?;
      cluster
        .b
        .engine
        .refresh_cluster_view(TimeoutBudget::empty())
        .await
        .map_err(err_str)?;
      assert!(
        !cluster
          .b
          .engine
          .cluster_view
          .borrow()
          .node_lease_li
          .iter()
          .any(|lease| lease.node_id.get() == u64::from(NODE_A)),
        "an expired node lease must leave the peer cluster view"
      );
      let mut expired = held;
      expired.expire_ts_ms = 1;
      cluster
        .a
        .engine
        .catalog
        .put_raw(
          &advisory_lock_key(tenant.tenant_id.get(), db.db_id.get(), lock_id),
          &expired.encode(),
          TimeoutBudget::empty(),
        )
        .await
        .map_err(err_str)?;
      assert_eq!(
        scalar(&mut client_b, "SELECT pg_try_advisory_lock(42)").await?,
        "t"
      );
      try_conn_lease(Rc::clone(&cluster.b.engine))
        .await?
        .map_err(|err| format!("the peer must reclaim the released slot: {err}"))?;
      client_a.close().await;
      client_b.close().await;
      cluster.b.stop.trigger();
      cluster.a.admin_stop.trigger();
      cluster.b.admin_stop.trigger();
      Ok::<(), String>(())
    }))
  })
}

#[test]
fn graceful_drain_reports_503_and_peer_keeps_data() -> TestResult {
  on_test_stack(|| {
    let runtime = Runtime::new().map_err(|err| err.to_string())?;
    runtime.block_on(Box::pin(async {
      let cluster = start_cluster().await?;
      sleep(Duration::from_millis(20)).await;
      let health = http_get(cluster.a.admin, "/healthz").await?;
      assert!(
        health.starts_with("HTTP/1.1 200"),
        "healthy peer must answer 200: {health}"
      );
      let mut client_a = connect(&cluster.a).await?;
      exec(
        &mut client_a,
        "CREATE TABLE drain_rows (id int8 PRIMARY KEY, payload text)",
      )
      .await?;
      exec(
        &mut client_a,
        "INSERT INTO drain_rows VALUES (1, 'kept'), (2, 'kept')",
      )
      .await?;
      // Drain the health latch before the listener closes so the admin
      // surface reports the graceful state immediately.
      cluster.a.ready.set(false);
      let draining = http_get(cluster.a.admin, "/healthz").await?;
      assert!(
        draining.starts_with("HTTP/1.1 503") && draining.contains("draining"),
        "draining peer must answer 503: {draining}"
      );
      cluster.a.stop.trigger();
      sleep(Duration::from_millis(100)).await;
      assert!(
        Wire::connect(&cluster.a).await.is_err(),
        "a draining peer must refuse new handshakes"
      );
      let mut client_b = connect(&cluster.b).await?;
      assert_eq!(
        scalar(&mut client_b, "SELECT count(*) FROM drain_rows").await?,
        "2"
      );
      client_a.close().await;
      client_b.close().await;
      cluster.a.admin_stop.trigger();
      cluster.b.stop.trigger();
      cluster.b.admin_stop.trigger();
      Ok::<(), String>(())
    }))
  })
}
