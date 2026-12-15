//! Multi-thread cross-core Valkey mesh tests over production rendezvous and pumps.
//!
//! Spawns pinned worker threads wired via `mesh::ring_li` +
//! `mesh::resolve_wake_mesh` + `ValkeyWakeMesh::bind_runtime` +
//! `ValkeyServer::with_core_mesh` and verifies cross-thread `WAIT` alignment,
//! `PUBLISH`/`SUBSCRIBE` delivery without manual `add_remote_peer`, and
//! zero residual registration after disconnect or unsubscribe.

#![cfg(feature = "valkey")]

use core::{fmt::Display, str::from_utf8, time::Duration};
use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_base::{
  AuthCredential, EngineKind, Error as BaseError, KeyspaceId, RoleId, RoleScope, TenantId,
  TimeoutCeiling, Tso,
};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_net::{CoreServer, ListenerCfg, NetListener, Shutdown};
use anydb_srv::server::{
  mesh::{placed_core_cnt, resolve_wake_mesh, ring_li},
  valkey_server,
};
use anydb_tenant::{
  EnabledEngineSet, EngineAllocation, TenantMeta, TenantRole, TenantSnapshot, TiKvTenantStore,
};
use anydb_usage::channel_pair;
use anydb_valkey_server::{
  ActiveSessionTable, ValkeyAuth, ValkeyAuthPlane, ValkeyBackend, ValkeyWakeMesh, core_cfg,
};
use hio::{
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  chan::{MAsyncTx, mpmc},
  current_net_core, run_each, spawn_local,
  tcp::TcpStream,
  time::{sleep, timeout},
  topo::Placement,
};

type TestResult<T = ()> = Result<T, BaseError>;

/// Deadline for cross-thread TCP operations.
const TEST_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, PartialEq, Eq)]
enum Frame {
  Status(Vec<u8>),
  Error(Vec<u8>),
  Integer(i64),
  Bulk(Option<Vec<u8>>),
  Array(Vec<Frame>),
}

/// Sends shutdown signals on drop so worker threads never hang if a client fails.
struct StopOnDrop {
  tx: MAsyncTx<mpmc::Ring<()>>,
  cnt: usize,
}

impl Drop for StopOnDrop {
  fn drop(&mut self) {
    for _ in 0..self.cnt {
      let _ = self.tx.try_send(());
    }
  }
}

fn io_error(err: impl Display) -> BaseError {
  BaseError::Io(io::Error::other(err.to_string()))
}

fn encode_command(arg_li: &[&[u8]]) -> Vec<u8> {
  let mut out = format!("*{}\r\n", arg_li.len()).into_bytes();
  for arg in arg_li {
    out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
    out.extend_from_slice(arg);
    out.extend_from_slice(b"\r\n");
  }
  out
}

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

async fn recv_frame(stream: &mut TcpStream, buf: &mut Vec<u8>) -> TestResult<Vec<u8>> {
  loop {
    if let Some((_, pos)) = parse_frame(buf) {
      let out = buf[..pos].to_vec();
      buf.drain(..pos);
      return Ok(out);
    }
    let (res, chunk) = stream.read(vec![0_u8; 4096]).await;
    let cnt = res.map_err(io_error)?;
    if cnt == 0 {
      return Err(io_error("unexpected end of stream"));
    }
    buf.extend_from_slice(&chunk[..cnt]);
  }
}

async fn call_tcp(
  stream: &mut TcpStream,
  read_buf: &mut Vec<u8>,
  arg_li: &[&[u8]],
) -> TestResult<Vec<u8>> {
  stream
    .write_all(encode_command(arg_li))
    .await
    .0
    .map_err(io_error)?;
  stream.flush().await.map_err(io_error)?;
  recv_frame(stream, read_buf).await
}

async fn send_tcp(stream: &mut TcpStream, arg_li: &[&[u8]]) -> TestResult {
  stream
    .write_all(encode_command(arg_li))
    .await
    .0
    .map_err(io_error)?;
  stream.flush().await.map_err(io_error)
}

async fn dial(addr: SocketAddr) -> TestResult<TcpStream> {
  TcpStream::connect(current_net_core(), addr)
    .await
    .map_err(io_error)
}

fn tenant_snapshot(tenant_id: TenantId, name: &str) -> TenantSnapshot {
  let mut enabled = EnabledEngineSet::NONE;
  enabled.insert(EngineKind::Valkey);
  TenantSnapshot {
    meta: TenantMeta {
      tenant_id,
      name: name.into(),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      require_tls: false,
      enabled_engine_set: enabled,
    },
    commit_ts: Tso::ZERO,
    allocation_li: vec![EngineAllocation::new(tenant_id, EngineKind::Valkey, 1, 0)],
    role_li: vec![TenantRole {
      user_id: None,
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
  }
}

fn seeded_auth(
  cluster: &MockCluster,
  keyspace_id: KeyspaceId,
  node_id: u32,
  core_id: u32,
) -> Rc<ValkeyAuthPlane<MockTiKvClient>> {
  let store = TiKvTenantStore::new(MockTiKvClient::new(
    cluster.clone(),
    KeyspaceCodec::new(keyspace_id, "valkey"),
  ));
  let auth = ValkeyAuth::with_tikv_node(16, store, node_id, core_id)
    .expect("valkey auth plane")
    .with_default_tenant("acme");
  auth
    .install_snapshot(tenant_snapshot(TenantId::new(1), "acme"))
    .expect("acme snapshot");
  Rc::new(auth)
}

fn spawn_wired_core(
  node_id: u32,
  core_id: u32,
  wake_mesh: ValkeyWakeMesh,
  stop: &Shutdown,
) -> TestResult<SocketAddr> {
  let cluster = MockCluster::new();
  let raw_id = cluster.add_keyspace("valkey").id.unwrap_or(1).max(1);
  let keyspace_id = KeyspaceId::new(raw_id.min(0x00FF_FFFF)).expect("keyspace id");
  let auth = seeded_auth(&cluster, keyspace_id, node_id, core_id);
  let backend = ValkeyBackend::from_parts_with_pd(
    MockTiKvClient::new(cluster.clone(), KeyspaceCodec::new(keyspace_id, "valkey")),
    keyspace_id,
    "valkey",
    1_024,
    cluster.clone(),
  );
  let (backend, server_mesh) = wake_mesh.bind_runtime(backend, stop);
  let (usage, _rx) = channel_pair(64);
  let control = MockTiKvClient::new(cluster, KeyspaceCodec::new(keyspace_id, "valkey"));
  let server = valkey_server(
    auth,
    backend,
    control,
    Rc::new(ActiveSessionTable::new()),
    usage,
    u64::from(node_id),
  )
  .with_core_id(core_id)
  .with_core_mesh(server_mesh);
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io_error)?;
  let addr = listener.tcp_addr().map_err(io_error)?;
  let hook = server.hook();
  let mut cfg = core_cfg();
  cfg.idle_park_delay = Duration::from_secs(5);
  let core_srv = CoreServer::build(listener, server, hook, cfg, stop.clone()).map_err(io_error)?;
  spawn_local(async move {
    let _ = core_srv.run().await;
  });
  Ok(addr)
}

async fn run_cross_thread_clients(addr0: SocketAddr, addr1: SocketAddr) -> TestResult {
  // 1. Replica on core 0 -> parked WAIT on core 1 wakes immediately without polling.
  let mut replica = dial(addr0).await?;
  let mut rep_buf = Vec::new();
  assert_eq!(
    call_tcp(
      &mut replica,
      &mut rep_buf,
      &[b"REPLCONF", b"listening-port", b"6380"]
    )
    .await?,
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut replica, &mut rep_buf, &[b"REPLCONF", b"capa", b"eof"]).await?,
    b"+OK\r\n"
  );
  let mut writer = dial(addr1).await?;
  let mut writer_buf = Vec::new();
  send_tcp(&mut writer, &[b"WAIT", b"1", b"5000"]).await?;
  sleep(Duration::from_millis(30)).await;
  send_tcp(&mut replica, &[b"PSYNC", b"?", b"-1"]).await?;

  let wait_reply = timeout(TEST_TIMEOUT, recv_frame(&mut writer, &mut writer_buf))
    .await
    .map_err(|_| io_error("WAIT across real threads timed out"))??;
  assert_eq!(decode_one(&wait_reply), Frame::Integer(1));

  // 2. Replica disconnect removes the sibling registration so WAIT returns 0.
  drop(replica);
  let mut cleared = false;
  for _ in 0..60 {
    let after_drop = call_tcp(&mut writer, &mut writer_buf, &[b"WAIT", b"1", b"20"]).await?;
    if decode_one(&after_drop) == Frame::Integer(0) {
      cleared = true;
      break;
    }
    sleep(Duration::from_millis(30)).await;
  }
  assert!(
    cleared,
    "disconnected replica must clear sibling WAIT summary"
  );

  // 3. Cross-thread PUBLISH on core 0 reaches subscriber on core 1 immediately.
  let mut sub = dial(addr1).await?;
  let mut sub_buf = Vec::new();
  send_tcp(&mut sub, &[b"SUBSCRIBE", b"ch:mesh"]).await?;
  let _ = recv_frame(&mut sub, &mut sub_buf).await?;

  let mut publisher = dial(addr0).await?;
  let mut pub_buf = Vec::new();
  let _ = call_tcp(
    &mut publisher,
    &mut pub_buf,
    &[b"PUBLISH", b"ch:mesh", b"once"],
  )
  .await?;
  let pushed = timeout(TEST_TIMEOUT, recv_frame(&mut sub, &mut sub_buf))
    .await
    .map_err(|_| io_error("cross-thread PUBLISH timed out"))??;
  assert!(
    pushed.windows(4).any(|win| win == b"once"),
    "expected cross-core publish payload, got {:?}",
    from_utf8(&pushed)
  );

  // 4. Unsubscribe leaves no residual registration.
  let _ = call_tcp(&mut sub, &mut sub_buf, &[b"UNSUBSCRIBE", b"ch:mesh"]).await?;
  let numsub = call_tcp(
    &mut writer,
    &mut writer_buf,
    &[b"PUBSUB", b"NUMSUB", b"ch:mesh"],
  )
  .await?;
  assert_eq!(
    decode_one(&numsub),
    Frame::Array(vec![
      Frame::Bulk(Some(b"ch:mesh".to_vec())),
      Frame::Integer(0)
    ])
  );
  Ok(())
}

/// Multi-thread pinned cores wired via the production rendezvous align `WAIT`
/// across OS threads, deliver cross-thread `PUBLISH`, and clean up on
/// replica disconnect and subscriber unsubscribe.
#[test]
fn multi_thread_production_rendezvous_wires_wait_and_pubsub() {
  let core_cnt = placed_core_cnt(2, &[]).expect("topology probe");
  assert!(
    core_cnt >= 1,
    "at least one CPU must be allowed for placement"
  );
  let server_cnt = 2_usize;
  let total_thread = 3_usize;
  let pair_li = ring_li(server_cnt);
  let (addr_tx, addr_rx) = mpmc::bounded_async::<(usize, SocketAddr)>(server_cnt);
  let (stop_tx, stop_rx) = mpmc::bounded_async::<()>(server_cnt);

  let outcome_li = run_each(total_thread, Placement::Auto, move |ctx| {
    let pair_li = pair_li.clone();
    let addr_tx = addr_tx.clone();
    let addr_rx = addr_rx.clone();
    let stop_tx = stop_tx.clone();
    let stop_rx = stop_rx.clone();
    async move {
      if ctx.core_idx < server_cnt {
        let stop = Shutdown::new();
        let bridge_stop = stop.clone();
        spawn_local(async move {
          let _ = stop_rx.recv().await;
          bridge_stop.trigger();
        });
        let wake_mesh =
          resolve_wake_mesh(ctx.local_wake(), ctx.core_idx, server_cnt, &pair_li, &stop)
            .await
            .map_err(|err| err.to_string())?;
        let core_id = u32::try_from(ctx.core_idx).unwrap_or(0);
        let addr =
          spawn_wired_core(77, core_id, wake_mesh, &stop).map_err(|err| err.to_string())?;
        addr_tx
          .send((ctx.core_idx, addr))
          .await
          .map_err(|err| err.to_string())?;
        stop.wait().await;
        return Ok::<(), String>(());
      }

      let _stop_guard = StopOnDrop {
        tx: stop_tx,
        cnt: server_cnt,
      };
      let mut addr_pair = [None, None];
      for _ in 0..server_cnt {
        let (idx, addr) = timeout(TEST_TIMEOUT, addr_rx.recv())
          .await
          .map_err(|_| String::from("timed out waiting for core address"))?
          .map_err(|err| err.to_string())?;
        addr_pair[idx] = Some(addr);
      }
      let addr0 = addr_pair[0].ok_or_else(|| String::from("missing core 0 address"))?;
      let addr1 = addr_pair[1].ok_or_else(|| String::from("missing core 1 address"))?;
      run_cross_thread_clients(addr0, addr1)
        .await
        .map_err(|err| err.to_string())
    }
  })
  .expect("run_each multi-core mesh test");
  for outcome in outcome_li {
    outcome.expect("worker core outcome");
  }
}
