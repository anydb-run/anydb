//! Shared fixture of the stateless high-availability integration suite.

use core::{cell::Cell, error, fmt::Debug, net::SocketAddr, str::from_utf8};
use std::{rc::Rc, thread::Builder};

use anydb::{AnyDbConfig, PgTenantAuth, cluster::LocalAbortHook};
use anydb_base::{DatabaseId, NodeId, TenantId, TimeoutBudget, TimeoutCeiling};
use anydb_cli::{
  cfg::SslMode,
  wire::{ClientCfg, PgClient},
};
use anydb_engine_spi::RawConn;
use anydb_kv_mock::MockCluster;
use anydb_net::{CancelRegistry, ListenerCfg, NetListener, Shutdown, TlsMode};
use anydb_pg_net::{Endpoint, Listener, NetCfg, PgStream, StreamCfg, dial};
use anydb_pg_proto::{
  BeMessage, ClientExchange, FeMessage, FeStartupPacket, ProtocolVersion, SCRAM_SHA_256,
  SaslInitialResponse, SaslResponse, ServerSecret, StartupParamBuilder,
};
use anydb_pg_server::{IdleSweepSlot, ServerCfg, idle_cancel_map};
use anydb_srv::admin::{AdminResponse, MetricsSnapshot, route_with_health};
use hio::{
  Either,
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  current_net_core, select, spawn_local,
  tcp::TcpStream,
};

use crate::support::{MockEngine, MockServer, clone_node, engine_parts, hook, opener};

/// Result alias of every scenario in this suite.
pub(crate) type TestResult = Result<(), Box<dyn error::Error>>;

/// Tenant seeded on both compute nodes.
pub(crate) const TENANT: &str = "ha_tenant";
/// Database seeded on both compute nodes.
pub(crate) const DATABASE: &str = "ha_db";
/// Login role seeded on both compute nodes.
pub(crate) const ROLE: &str = "ha_role";
/// Login password seeded on both compute nodes.
pub(crate) const PASSWORD: &str = "ha-secret";
/// Stack size of the single-threaded test runtime.
const STACK: usize = 32 * 1024 * 1024;
/// First compute node id.
pub(crate) const NODE_A: u32 = 10;
/// Second compute node id.
pub(crate) const NODE_B: u32 = 11;

/// Runs `body` on a dedicated thread with the worker stack size of production.
pub(crate) fn on_test_stack<F>(body: F) -> TestResult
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

/// Renders one test failure without flattening it into an opaque string.
pub(crate) fn err_str(err: impl Debug) -> String {
  format!("{err:?}")
}

/// One running compute node of the suite.
pub(crate) struct Peer {
  /// Engine of the node.
  pub(crate) engine: Rc<MockEngine>,
  /// PostgreSQL wire address.
  pub(crate) addr: SocketAddr,
  /// Admin HTTP address.
  pub(crate) admin: SocketAddr,
  /// Wire listener shutdown latch.
  pub(crate) stop: Shutdown,
  /// Admin listener shutdown latch.
  pub(crate) admin_stop: Shutdown,
  /// Health latch served by the admin endpoint.
  pub(crate) ready: Rc<Cell<bool>>,
}

/// Two compute nodes sharing one storage cluster.
pub(crate) struct HaCluster {
  /// First node.
  pub(crate) a: Peer,
  /// Second node.
  pub(crate) b: Peer,
  /// Tenant shared by both nodes.
  pub(crate) tenant_id: TenantId,
  /// Database shared by both nodes.
  pub(crate) db_id: DatabaseId,
}

/// Starts two peers with the default server configuration.
pub(crate) async fn start_cluster() -> Result<HaCluster, String> {
  start_cluster_with(ServerCfg {
    tls_mode: TlsMode::Disabled,
    ..ServerCfg::default()
  })
  .await
}

/// Starts two peers with an explicit server configuration.
pub(crate) async fn start_cluster_with(server_cfg: ServerCfg) -> Result<HaCluster, String> {
  let cfg = AnyDbConfig::default();
  let (mut node_a, cluster) = engine_parts(&cfg).map_err(err_str)?;
  node_a.node_id =
    NodeId::new(u64::from(NODE_A)).ok_or_else(|| String::from("node id must be non-zero"))?;
  node_a.set_core_id(0).map_err(err_str)?;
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
  let engine_b = Rc::new(clone_node(&engine_a, &cfg, NODE_B).map_err(err_str)?);
  engine_b.mark_db_stale(tenant.tenant_id, db.db_id, 0, None);
  engine_b
    .ensure_db_loaded(tenant.tenant_id, db.db_id, TimeoutBudget::empty())
    .await
    .map_err(err_str)?;
  // Publish both node leases so a superuser can address a peer by its
  // cluster-wide broadcast pid.
  engine_a
    .publish_node_lease(TimeoutBudget::empty())
    .await
    .map_err(err_str)?;
  engine_b
    .publish_node_lease(TimeoutBudget::empty())
    .await
    .map_err(err_str)?;
  let a = start_peer(
    Rc::clone(&engine_a),
    cluster.clone(),
    NODE_A,
    server_cfg.clone(),
  )
  .await?;
  let b = start_peer(Rc::clone(&engine_b), cluster, NODE_B, server_cfg).await?;
  Ok(HaCluster {
    a,
    b,
    tenant_id: tenant.tenant_id,
    db_id: db.db_id,
  })
}

/// Starts one compute node on top of an initialized engine.
async fn start_peer(
  engine: Rc<MockEngine>,
  cluster: MockCluster,
  node_id: u32,
  mut server_cfg: ServerCfg,
) -> Result<Peer, String> {
  server_cfg.node_id = node_id;
  let net_cfg = server_cfg.listener_cfg(NetCfg::default());
  let listener = Listener::bind_tcp(current_net_core(), "127.0.0.1:0", net_cfg).map_err(err_str)?;
  let addr = listener.tcp_addr().map_err(err_str)?;
  let stop = Shutdown::new();
  let auth = PgTenantAuth::new(Rc::clone(&engine), 0, Some(TENANT)).map_err(err_str)?;
  // Mirror the production worker wiring: the engine hook shares the wire
  // registry, the parked-cancel table and the sweep waker with the server.
  let registry = CancelRegistry::new().map_err(err_str)?;
  let idle_cancel = idle_cancel_map();
  let idle_sweep = IdleSweepSlot::default();
  engine.register_local_abort_hook(
    0,
    LocalAbortHook::new(
      registry.clone(),
      Rc::clone(&idle_cancel),
      idle_sweep.clone(),
    ),
  );
  let server = MockServer::new(server_cfg, auth, None, hook(Rc::clone(&engine)))
    .map_err(err_str)?
    .with_cancel_registry(registry)
    .with_idle_cancel(idle_cancel, idle_sweep);
  let opener = opener(Rc::clone(&engine), cluster);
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

/// Renders one routed admin response as a raw HTTP/1.1 message.
fn render_admin(rendered: &AdminResponse) -> Vec<u8> {
  let reason = match rendered.status {
    200 => "OK",
    404 => "Not Found",
    405 => "Method Not Allowed",
    503 => "Service Unavailable",
    _ => "",
  };
  format!(
    "HTTP/1.1 {} {reason}\r\ncontent-type: {}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
    rendered.status,
    rendered.content_type,
    rendered.body.len(),
    rendered.body
  )
  .into_bytes()
}

/// Serves the minimal admin HTTP surface used by the health and drain cases.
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
            let (res, _) = stream.write_all(render_admin(&response)).await;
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

/// Issues one HTTP request and returns the whole response.
pub(crate) async fn http_get(addr: SocketAddr, path: &str) -> Result<String, String> {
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

/// Opens one authenticated high-level client against a peer.
pub(crate) async fn connect(peer: &Peer) -> Result<PgClient, String> {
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

/// Executes one statement and discards its result.
pub(crate) async fn exec(client: &mut PgClient, sql: &str) -> Result<(), String> {
  client.execute(sql).await.map_err(err_str)?;
  Ok(())
}

/// Executes one query and renders its first cell.
pub(crate) async fn scalar(client: &mut PgClient, sql: &str) -> Result<String, String> {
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

/// Raw protocol connection used to observe frames the high-level client hides.
pub(crate) struct Wire {
  /// Framed transport.
  pub(crate) stream: PgStream<anydb_net::IoStream>,
  /// Backend process id from `BackendKeyData`.
  pub(crate) pid: i32,
  /// Cancel secret from `BackendKeyData`.
  pub(crate) secret: Vec<u8>,
}

impl Wire {
  /// Authenticates one raw protocol connection.
  pub(crate) async fn connect(peer: &Peer) -> Result<Self, String> {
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

  /// Runs one simple-query round trip and returns the first error diagnostic.
  pub(crate) async fn query(&mut self, sql: &str) -> Result<(), String> {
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

  /// Waits for the next notification frame.
  pub(crate) async fn notification(&mut self) -> Result<(String, String), String> {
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

  /// Waits for the cancellation diagnostic of a parked connection.
  pub(crate) async fn cancel_error(&mut self) -> Result<String, String> {
    loop {
      let Some(frame) = self.stream.read_frame().await.map_err(err_str)? else {
        return Err(String::from("server closed before the cancel diagnostic"));
      };
      if frame.tag == b'E'
        && let BeMessage::ErrorResponse(err) =
          BeMessage::parse_body(frame.tag, frame.body).map_err(err_str)?
      {
        return Ok(err.sqlstate.to_string());
      }
    }
  }
}

/// Encodes one front-end message into its length-prefixed frame.
pub(crate) fn encode(message: FeMessage<'_>) -> Result<Vec<u8>, String> {
  let mut out = Vec::new();
  message.encode(&mut out).map_err(err_str)?;
  Ok(out)
}

/// Sends one `CancelRequest` and waits until the peer closes the connection.
///
/// Waiting for the close guarantees the target server has fully processed the
/// request, which the source-rate-limit case depends on.
pub(crate) async fn send_cancel(peer: &Peer, pid: i32, secret: &[u8]) -> Result<(), String> {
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
  while stream.read_frame().await.map_err(err_str)?.is_some() {}
  Ok(())
}
