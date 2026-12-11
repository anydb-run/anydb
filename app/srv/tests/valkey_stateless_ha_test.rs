//! Stateless Valkey compute peers sharing one storage cluster.
//!
//! The suite starts two listener cores over one simulator cluster and drives
//! cross-node key, Lua and ACL traffic through the real RESP wire. The health
//! route is checked separately because the listener itself serves no HTTP.

#![cfg(feature = "valkey")]

use core::time::Duration;
use std::{
  error, io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
  str::from_utf8,
};

use anydb_base::{
  AuthCredential, EngineKind, KeyspaceId, RoleId, RoleScope, TenantId, TimeoutCeiling, Tso,
};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_net::{CoreServer, ListenerCfg, NetListener, Shutdown};
use anydb_srv::admin::{MetricsSnapshot, route_with_health};
use anydb_tenant::{
  EnabledEngineSet, EngineAllocation, TenantMeta, TenantRole, TenantSnapshot, TiKvTenantStore,
};
use anydb_valkey_server::{
  ActiveSessionTable, ValkeyAuth, ValkeyAuthPlane, ValkeyBackend, ValkeyServer, core_cfg,
  meta_codec::client_node_id,
};
use hio::{
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  net::current_net_core,
  spawn_local,
  tcp::TcpStream,
};

type TestError = Box<dyn error::Error>;
type TestResult = Result<(), TestError>;
type AuthPlane = Rc<ValkeyAuthPlane<MockTiKvClient>>;

const LUA_LIB: &[u8] = b"#!lua name=ha_lib\nredis.register_function('ha_incr', function(keys, args)\n  return redis.call('INCRBY', keys[1], tonumber(args[1]))\nend)\n";

fn encode_command(arg_li: &[&[u8]]) -> Vec<u8> {
  let mut out = format!("*{}\r\n", arg_li.len()).into_bytes();
  for arg in arg_li {
    out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
    out.extend_from_slice(arg);
    out.extend_from_slice(b"\r\n");
  }
  out
}

/// Minimal RESP reply used by the assertions of this suite.
#[derive(Debug, PartialEq, Eq)]
enum Frame {
  Status(Vec<u8>),
  Error(Vec<u8>),
  Integer(i64),
  Bulk(Option<Vec<u8>>),
  Array(Vec<Frame>),
}

/// Parses one complete RESP frame and returns it with the consumed width.
fn parse_frame(raw: &[u8]) -> Option<(Frame, usize)> {
  let tag = *raw.first()?;
  if matches!(tag, b'+' | b'-' | b':') {
    let end = raw.windows(2).position(|pair| pair == b"\r\n")?;
    let line = raw.get(1..end)?;
    let frame = match tag {
      b'+' => Frame::Status(line.to_vec()),
      b'-' => Frame::Error(line.to_vec()),
      _ => Frame::Integer(from_utf8(line).ok()?.parse().ok()?),
    };
    return Some((frame, end + 2));
  }
  if tag == b'$' {
    let end = raw.windows(2).position(|pair| pair == b"\r\n")?;
    let len: i64 = from_utf8(raw.get(1..end)?).ok()?.parse().ok()?;
    if len < 0 {
      return Some((Frame::Bulk(None), end + 2));
    }
    let len = usize::try_from(len).ok()?;
    let start = end + 2;
    let stop = start.checked_add(len)?;
    let frame = Frame::Bulk(Some(raw.get(start..stop)?.to_vec()));
    return Some((frame, stop + 2));
  }
  if tag == b'*' {
    let end = raw.windows(2).position(|pair| pair == b"\r\n")?;
    let cnt: i64 = from_utf8(raw.get(1..end)?).ok()?.parse().ok()?;
    if cnt < 0 {
      return Some((Frame::Array(Vec::new()), end + 2));
    }
    let cnt = usize::try_from(cnt).ok()?;
    let mut offset = end + 2;
    let mut item_li = Vec::with_capacity(cnt);
    for _ in 0..cnt {
      let (frame, width) = parse_frame(raw.get(offset..)?)?;
      offset = offset.checked_add(width)?;
      item_li.push(frame);
    }
    return Some((Frame::Array(item_li), offset));
  }
  None
}

fn decode_one(raw: &[u8]) -> Frame {
  let (frame, width) = parse_frame(raw).expect("complete resp frame");
  assert_eq!(width, raw.len(), "one reply per call");
  frame
}

async fn recv_frame(stream: &mut TcpStream, buf: &mut Vec<u8>) -> io::Result<Vec<u8>> {
  loop {
    if let Some((_, pos)) = parse_frame(buf) {
      let out = buf[..pos].to_vec();
      buf.drain(..pos);
      return Ok(out);
    }
    let (res, chunk) = stream.read(vec![0_u8; 4096]).await;
    let cnt = res?;
    if cnt == 0 {
      return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
    }
    buf.extend_from_slice(&chunk[..cnt]);
  }
}

async fn call_tcp(
  stream: &mut TcpStream,
  read_buf: &mut Vec<u8>,
  arg_li: &[&[u8]],
) -> io::Result<Vec<u8>> {
  stream.write_all(encode_command(arg_li)).await.0?;
  stream.flush().await?;
  recv_frame(stream, read_buf).await
}

/// Seeds one loginable default tenant on a peer.
fn seeded_auth(
  cluster: &MockCluster,
  keyspace_id: KeyspaceId,
  node_id: u32,
) -> Result<AuthPlane, TestError> {
  let store = TiKvTenantStore::new(MockTiKvClient::new(
    cluster.clone(),
    KeyspaceCodec::new(keyspace_id, "valkey"),
  ));
  let auth = ValkeyAuth::with_tikv_node(16, store, node_id, 0)?.with_default_tenant("anydb");
  let tenant_id = TenantId::new(1);
  let mut enabled = EnabledEngineSet::NONE;
  enabled.insert(EngineKind::Valkey);
  auth.install_snapshot(TenantSnapshot {
    meta: TenantMeta {
      tenant_id,
      name: "anydb".into(),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      require_tls: false,
      enabled_engine_set: enabled,
    },
    commit_ts: Tso::ZERO,
    allocation_li: vec![EngineAllocation::new(tenant_id, EngineKind::Valkey, 1, 0)],
    role_li: vec![TenantRole {
      tenant_id,
      engine: EngineKind::Valkey,
      role_id: RoleId::new(1),
      pg_oid: 10,
      name: "default".into(),
      scope: RoleScope::TenantAdmin,
      allowed_db_id: None,
      can_create_db: false,
      can_create_role: false,
      can_replicate: false,
      credential: AuthCredential::None,
      bypass_rls: false,
      can_login: true,
      timeout_ceiling: TimeoutCeiling::default(),
      conn_limit: -1,
      valid_until_us: None,
    }],
    acl_li: Vec::new(),
    binding_li: Vec::new(),
  })?;
  Ok(Rc::new(auth))
}

/// Starts one Valkey listener peer over the shared cluster.
fn spawn_peer(
  cluster: &MockCluster,
  keyspace_id: KeyspaceId,
  node_id: u64,
) -> Result<(SocketAddr, Shutdown), TestError> {
  let auth = seeded_auth(cluster, keyspace_id, u32::try_from(node_id)?)?;
  let backend = Rc::new(ValkeyBackend::from_parts(
    MockTiKvClient::new(cluster.clone(), KeyspaceCodec::new(keyspace_id, "valkey")),
    keyspace_id,
    "valkey",
    1_024,
  ));
  let server = ValkeyServer::with_backend(auth, backend)
    .with_shared_active_table(Rc::new(ActiveSessionTable::new()))
    .with_node_id(node_id);
  let core = current_net_core();
  let listener = NetListener::bind_tcp(core, (Ipv4Addr::LOCALHOST, 0), ListenerCfg::default())?;
  let addr = listener.tcp_addr()?;
  let stop = Shutdown::new();
  let hook = server.hook();
  let mut cfg = core_cfg();
  cfg.idle_park_delay = Duration::from_secs(5);
  let mut core_srv = CoreServer::build(listener, server, hook, cfg, stop.clone())?;
  spawn_local(async move {
    let _ = core_srv.run().await;
  });
  Ok((addr, stop))
}

#[hio::test]
async fn two_peers_share_keys_lua_and_acl() -> TestResult {
  let cluster = MockCluster::new();
  let raw_id = cluster.add_keyspace("valkey").id.unwrap_or(1).max(1);
  let keyspace_id = KeyspaceId::new(raw_id.min(0x00FF_FFFF))?;
  let (addr_a, stop_a) = spawn_peer(&cluster, keyspace_id, 10)?;
  let (addr_b, stop_b) = spawn_peer(&cluster, keyspace_id, 11)?;

  let mut node_a = TcpStream::connect(current_net_core(), addr_a).await?;
  let mut buf_a = Vec::new();
  let mut node_b = TcpStream::connect(current_net_core(), addr_b).await?;
  let mut buf_b = Vec::new();

  // Cross-node key visibility in a non-zero logical database.
  assert_eq!(
    call_tcp(&mut node_a, &mut buf_a, &[b"SELECT", b"5"]).await?,
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut node_a, &mut buf_a, &[b"SET", b"ha:k", b"7"]).await?,
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut node_b, &mut buf_b, &[b"SELECT", b"5"]).await?,
    b"+OK\r\n"
  );
  let got = call_tcp(&mut node_b, &mut buf_b, &[b"GET", b"ha:k"]).await?;
  assert_eq!(decode_one(&got), Frame::Bulk(Some(b"7".to_vec())));

  // A cross-node write between WATCH and EXEC aborts the transaction.
  assert_eq!(
    call_tcp(&mut node_a, &mut buf_a, &[b"SET", b"ha:w", b"1"]).await?,
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut node_a, &mut buf_a, &[b"WATCH", b"ha:w"]).await?,
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut node_a, &mut buf_a, &[b"MULTI"]).await?,
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut node_a, &mut buf_a, &[b"SET", b"ha:w", b"2"]).await?,
    b"+QUEUED\r\n"
  );
  assert_eq!(
    call_tcp(&mut node_b, &mut buf_b, &[b"SET", b"ha:w", b"3"]).await?,
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut node_a, &mut buf_a, &[b"EXEC"]).await?,
    b"*-1\r\n",
    "a concurrent peer write must abort the watched transaction"
  );

  // A library loaded on peer A is callable on peer B.
  assert_eq!(
    decode_one(
      &call_tcp(
        &mut node_a,
        &mut buf_a,
        &[b"FUNCTION", b"LOAD", b"REPLACE", LUA_LIB]
      )
      .await?
    ),
    Frame::Bulk(Some(b"ha_lib".to_vec()))
  );
  let bumped = call_tcp(
    &mut node_b,
    &mut buf_b,
    &[b"FCALL", b"ha_incr", b"1", b"ha:k", b"5"],
  )
  .await?;
  assert_eq!(decode_one(&bumped), Frame::Integer(12));

  // A runtime ACL user created on peer A authenticates on peer B.
  assert_eq!(
    call_tcp(
      &mut node_a,
      &mut buf_a,
      &[
        b"ACL",
        b"SETUSER",
        b"ha$user",
        b"reset",
        b"on",
        b">ha-secret",
        b"allkeys",
        b"db=5",
        b"+@all",
      ],
    )
    .await?,
    b"+OK\r\n"
  );
  let mut user_b = TcpStream::connect(current_net_core(), addr_b).await?;
  let mut user_buf = Vec::new();
  assert_eq!(
    call_tcp(
      &mut user_b,
      &mut user_buf,
      &[b"AUTH", b"ha$user", b"ha-secret"]
    )
    .await?,
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut user_b, &mut user_buf, &[b"SELECT", b"5"]).await?,
    b"+OK\r\n"
  );
  let user_get = call_tcp(&mut user_b, &mut user_buf, &[b"GET", b"ha:k"]).await?;
  assert_eq!(decode_one(&user_get), Frame::Bulk(Some(b"12".to_vec())));

  // A search index created on peer A is queryable on peer B.
  assert_eq!(
    call_tcp(
      &mut node_a,
      &mut buf_a,
      &[
        b"FT.CREATE",
        b"ha_idx",
        b"ON",
        b"HASH",
        b"PREFIX",
        b"1",
        b"doc:",
        b"SCHEMA",
        b"title",
        b"TEXT",
      ],
    )
    .await?,
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(
      &mut node_a,
      &mut buf_a,
      &[b"HSET", b"doc:1", b"title", b"hello world"],
    )
    .await?,
    b":1\r\n"
  );
  let found = call_tcp(
    &mut node_b,
    &mut buf_b,
    &[b"FT.SEARCH", b"ha_idx", b"hello"],
  )
  .await?;
  let Frame::Array(item_li) = decode_one(&found) else {
    panic!("FT.SEARCH must return an array");
  };
  assert!(
    item_li.contains(&Frame::Bulk(Some(b"doc:1".to_vec()))),
    "peer B must observe the index built by peer A"
  );

  // Cluster-encoded client ids expose the owning node in their high bits.
  let id_out = call_tcp(&mut user_b, &mut user_buf, &[b"CLIENT", b"ID"]).await?;
  let Frame::Integer(client_id) = decode_one(&id_out) else {
    panic!("CLIENT ID must return an integer");
  };
  assert_eq!(client_node_id(u64::try_from(client_id)?), 11);

  // Killing peer A leaves peer B serving the same state with no loss.
  stop_a.trigger();
  let survived = call_tcp(&mut node_b, &mut buf_b, &[b"GET", b"ha:k"]).await?;
  assert_eq!(decode_one(&survived), Frame::Bulk(Some(b"12".to_vec())));

  stop_b.trigger();
  Ok(())
}

#[test]
fn health_route_reports_ready_then_failed_peer() {
  let snapshot = MetricsSnapshot::default();
  assert_eq!(route_with_health("/healthz", &snapshot, true).status, 200);
  assert_eq!(route_with_health("/healthz", &snapshot, false).status, 503);
}
