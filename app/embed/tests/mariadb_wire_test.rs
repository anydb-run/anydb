//! Standalone `feature = "mariadb"` assembly: the embedded crate mounts the
//! MariaDB wire server and executes SQL over the shared storage engine.

#![cfg(feature = "mariadb")]

use std::{
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb::{mariadb_server, module_desc};
use anydb_base::{AuthCredential, EngineKind, RoleId, RoleScope, TenantId, TimeoutCeiling, Tso};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_mariadb_proto::{
  AuthPlugin, CLIENT_CONNECT_ATTRS, CLIENT_CONNECT_WITH_DB, CLIENT_DEPRECATE_EOF,
  CLIENT_PLUGIN_AUTH, CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA, CLIENT_PROTOCOL_41,
  CLIENT_SECURE_CONNECTION, COM_QUERY, ColumnDefinition41, HandshakeResponse41, HandshakeV10,
  MAX_SCRAMBLE_LEN, OkPacket, PacketHeader, PacketSplitter, TextRow, mysql_native_password,
  sha1_digest,
};
use anydb_mariadb_server::{MariaDbAuthPlane, MariaDbTenantStore, core_cfg, engine::MariaDbEngine};
use anydb_net::{CoreServer, ListenerCfg, NetListener, Shutdown};
use anydb_tenant::{
  AclRecord, EnabledEngineSet, EngineAllocation, TenantMeta, TenantRole, TenantSnapshot,
  TiKvTenantStore,
};
use hio::{
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  current_net_core, spawn_local,
  tcp::TcpStream,
};

/// Tenant routed by every test connection.
const TENANT: &str = "acme";
/// Login account.
const USER: &str = "alice";
/// Plain password of the account.
const PASSWORD: &str = "secret";
/// Tenant identifier of the snapshot.
const TENANT_ID: u64 = 1;
/// Role identifier of the account.
const ROLE_ID: u64 = 7;
/// Maximum packet size advertised by the test client.
const MAX_PACKET: u32 = 0x0100_0000;
/// Collation id advertised by the test client.
const CHARSET: u8 = 0x2d;

/// Builds the account snapshot served by the listener.
fn snapshot() -> TenantSnapshot {
  let stage1 = sha1_digest(PASSWORD.as_bytes());
  let stage2 = sha1_digest(&stage1);
  let tenant_id = TenantId::new(TENANT_ID);
  let role_id = RoleId::new(ROLE_ID);
  let mut enabled = EnabledEngineSet::NONE;
  enabled.insert(EngineKind::MariaDb);
  TenantSnapshot {
    meta: TenantMeta {
      tenant_id,
      name: TENANT.into(),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      require_tls: false,
      enabled_engine_set: enabled,
    },
    commit_ts: Tso::ZERO,
    allocation_li: vec![EngineAllocation::new(tenant_id, EngineKind::MariaDb, 7, 0)],
    role_li: vec![TenantRole {
      user_id: None,
      tenant_id,
      role_id,
      engine: EngineKind::MariaDb,
      pg_oid: 0,
      allowed_db_id: None,
      can_create_db: false,
      can_create_role: false,
      name: USER.into(),
      credential: AuthCredential::MysqlNative(stage2),
      scope: RoleScope::DatabaseScoped,
      can_login: true,
      bypass_rls: false,
      can_replicate: false,
      conn_limit: -1,
      valid_until_us: None,
      timeout_ceiling: TimeoutCeiling::default(),
    }],
    acl_li: Vec::<AclRecord>::new(),
    binding_li: Vec::new(),
  }
}

/// Minimal MariaDB wire client used by this suite.
struct Client {
  io: TcpStream,
  buf: Vec<u8>,
  seq: u8,
}

impl Client {
  async fn connect(addr: SocketAddr) -> Self {
    let io = TcpStream::connect(current_net_core(), addr)
      .await
      .expect("connect");
    Self {
      io,
      buf: Vec::new(),
      seq: 1,
    }
  }

  async fn login(mut self) -> Self {
    let (_, payload) = self.read_packet().await;
    let handshake = HandshakeV10::decode(&payload).expect("handshake");
    let mut scramble = [0_u8; MAX_SCRAMBLE_LEN];
    let len = handshake.scramble_copy(&mut scramble);
    let token = mysql_native_password(PASSWORD.as_bytes(), &scramble[..len]);
    let capability = CLIENT_PROTOCOL_41
      | CLIENT_SECURE_CONNECTION
      | CLIENT_PLUGIN_AUTH
      | CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA
      | CLIENT_CONNECT_WITH_DB
      | CLIENT_CONNECT_ATTRS
      | CLIENT_DEPRECATE_EOF;
    let attr = connect_attr(TENANT);
    let mut response = HandshakeResponse41::new(capability, MAX_PACKET, CHARSET, USER, &token);
    response.database = Some("appdb");
    response.auth_plugin_name = Some(AuthPlugin::MysqlNativePassword.name());
    response.connect_attr = Some(&attr);
    let mut body = Vec::with_capacity(96);
    response.encode(&mut body).expect("handshake response");
    let seq = self.seq;
    self.seq = self.seq.wrapping_add(1);
    self.write_packet(&body, seq).await;
    let (_, reply) = self.read_packet().await;
    assert_eq!(reply.first(), Some(&0x00), "login must succeed");
    self
  }

  async fn query(&mut self, sql: &str) -> Vec<Vec<u8>> {
    let mut payload = Vec::with_capacity(sql.len() + 1);
    payload.push(COM_QUERY);
    payload.extend_from_slice(sql.as_bytes());
    self.write_packet(&payload, 0).await;
    self.response().await
  }

  async fn read_packet(&mut self) -> (u8, Vec<u8>) {
    loop {
      if self.buf.len() >= 4 {
        let header = PacketHeader::decode(&self.buf).expect("packet header");
        let end = header.frame_len();
        if self.buf.len() >= end {
          let payload = self.buf[4..end].to_vec();
          self.buf.drain(..end);
          return (header.sequence_id, payload);
        }
      }
      let (res, chunk) = self.io.read(vec![0_u8; 8192]).await;
      let cnt = res.expect("read");
      if cnt == 0 {
        panic!("unexpected eof");
      }
      self.buf.extend_from_slice(&chunk[..cnt]);
    }
  }

  async fn write_packet(&mut self, payload: &[u8], seq: u8) {
    let mut raw = Vec::with_capacity(payload.len() + 4);
    for frame in PacketSplitter::new(payload, seq) {
      frame.encode_into(&mut raw);
    }
    self.io.write_all(raw).await.0.expect("write");
    self.io.flush().await.expect("flush");
  }

  async fn response(&mut self) -> Vec<Vec<u8>> {
    let (_, first) = self.read_packet().await;
    match first.first() {
      Some(&0x00) | Some(&0xff) | Some(&0xfe) => return vec![first],
      _ => {}
    }
    let column_cnt = usize::from(first[0]);
    let mut frame_li = vec![first];
    for _ in 0..column_cnt {
      frame_li.push(self.read_packet().await.1);
    }
    // CLIENT_DEPRECATE_EOF omits the EOF after the column definitions.
    loop {
      let (_, frame) = self.read_packet().await;
      let done = frame.first() == Some(&0xfe);
      frame_li.push(frame);
      if done {
        return frame_li;
      }
    }
  }
}

/// Builds the connection attributes routing the login to `tenant`.
fn connect_attr(tenant: &str) -> Vec<u8> {
  let mut out = Vec::new();
  out.push(7);
  out.extend_from_slice(b"_tenant");
  out.push(tenant.len() as u8);
  out.extend_from_slice(tenant.as_bytes());
  out
}

/// Decodes the rows of one text result set.
fn row_text_li(frame_li: &[Vec<u8>]) -> Vec<Vec<Option<String>>> {
  let Some(first) = frame_li.first() else {
    return Vec::new();
  };
  if matches!(first.first(), Some(&0x00) | Some(&0xff)) {
    return Vec::new();
  }
  let column_cnt = usize::from(first[0]);
  let start = column_cnt + 1;
  let end = frame_li.len().saturating_sub(1);
  frame_li[start..end]
    .iter()
    .map(|frame| {
      TextRow::decode(frame, column_cnt)
        .expect("text row")
        .value_iter()
        .map(|value| {
          value
            .expect("cell")
            .map(|raw| String::from_utf8_lossy(raw).into_owned())
        })
        .collect()
    })
    .collect()
}

/// Decodes the OK packet of one statement response.
fn ok(frame: &[u8]) -> OkPacket<'_> {
  OkPacket::decode(frame).expect("ok packet")
}

/// Builds an auth plane over a fresh mock tenant store.
fn auth_plane() -> MariaDbAuthPlane<MockTiKvClient> {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("keyspace");
  let store: MariaDbTenantStore<MockTiKvClient> =
    TiKvTenantStore::new(MockTiKvClient::new(cluster, codec));
  MariaDbAuthPlane::<MockTiKvClient>::with_tikv_node(8, store, 1, 0).expect("auth plane")
}

#[hio::test]
async fn embedded_mariadb_module_executes_sql_over_the_wire() {
  let desc = module_desc::<anydb::MariaDbModule>();
  assert_eq!(desc.kind, EngineKind::MariaDb);
  assert_eq!(desc.default_port, 3306);

  let auth = auth_plane();
  auth.install_snapshot(snapshot());
  // Build the engine from the simulator client directly: the wire suite must
  // run in a build that does not enable the server crate's `mock` factory.
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("keyspace");
  let sys_store = TiKvTenantStore::new(MockTiKvClient::new(cluster.clone(), codec.clone()));
  let engine: MariaDbEngine<MockTiKvClient> = MariaDbEngine::try_from_backend(
    MockTiKvClient::new(cluster.clone(), codec.clone()),
    MockTiKvClient::new(cluster, codec),
    sys_store,
  )
  .expect("static generic engine");
  let server = mariadb_server(auth)
    .with_engine(Rc::new(engine))
    .with_node_id(1);
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .expect("listener");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let hook = server.hook();
  let core =
    CoreServer::build(listener, server, hook, active_cfg(), stop.clone()).expect("core server");
  spawn_local(async move {
    let _ = core.run().await;
  });

  let mut client = Client::connect(addr).await.login().await;

  assert_eq!(
    client
      .query("CREATE TABLE wire (id BIGINT AUTO_INCREMENT PRIMARY KEY, v VARCHAR(16))")
      .await[0][0],
    0x00
  );
  let frame_li = client
    .query("INSERT INTO wire (v) VALUES ('a'), ('b')")
    .await;
  let packet = ok(&frame_li[0]);
  assert_eq!(packet.affected_row, 2);
  assert_eq!(packet.last_insert_id, 1);
  let frame_li = client.query("SELECT id, v FROM wire ORDER BY id").await;
  assert_eq!(
    row_text_li(&frame_li),
    vec![
      vec![Some(String::from("1")), Some(String::from("a"))],
      vec![Some(String::from("2")), Some(String::from("b"))],
    ]
  );
  let _ = ColumnDefinition41::decode(&frame_li[1]).expect("column definition");
  stop.trigger();
}

/// Keeps connections active between commands.
fn active_cfg() -> anydb_net::CoreCfg {
  anydb_net::CoreCfg {
    idle_park_delay: Duration::from_secs(5),
    ..core_cfg()
  }
}
