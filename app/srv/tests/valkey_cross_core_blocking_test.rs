//! Cross-core blocking queue isolation and CDC non-duplication tests.
//!
//! Verifies that cores wired via `mesh::ring_li` + `mesh::resolve_wake_mesh` +
//! `ValkeyWakeMesh::bind_runtime` + `ValkeyServer::with_core_mesh`:
//! 1. Route blocking queue wakes strictly by `(tenant_id, phys_db, db_epoch)` so
//!    cross-tenant same-key, same-tenant cross-DB, and `FLUSHDB` generation
//!    switches have zero crosstalk.
//! 2. Skip same-node `SYS_VALKEY_PUBSUB` CDC echoes while still delivering
//!    remote-node CDC publications once.
//! 3. Leave zero residual registrations on timeout, kill, or disconnect, and
//!    perform zero background polling when idle.

#![cfg(feature = "valkey")]

use core::{fmt::Display, slice::from_ref, str::from_utf8, time::Duration};
use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb::{AnyDbConfig, CoreClusterRuntime, RuntimeCdcFeed};
use anydb_base::{
  AuthCredential, EngineKind, Error as BaseError, KeyspaceId, Result as BaseResult, RoleId,
  RoleScope, TenantId, TimeoutCeiling, Tso,
};
use anydb_kv::{KeyspaceCodec, KvClient};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_net::{CoreServer, ListenerCfg, NetListener, Shutdown};
use anydb_runtime_mock::{MockCdcFeed, mock_cluster_runtime_with};
use anydb_srv::server::{
  mesh::{resolve_wake_mesh, ring_li},
  valkey_server,
};
use anydb_tenant::{
  EnabledEngineSet, EngineAllocation, TenantMeta, TenantRole, TenantSnapshot, TiKvTenantStore,
};
use anydb_usage::channel_pair;
use anydb_valkey_server::{
  ActiveSessionTable, CdcBatch, CdcRow, CdcRowFeed, DATA_CDC_RANGE_LI, ValkeyAuth, ValkeyAuthPlane,
  ValkeyBackend, ValkeyCdcHandle, ValkeyWakeMesh, apply_cdc_batch, consume_cdc_row_feed, core_cfg,
  meta_codec::{db_map_cdc_range, encode_pubsub_value},
};
use hio::{
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  current_net_core, spawn_local,
  tcp::TcpStream,
  time::{sleep, timeout},
  r#trait::IoDriver as _,
  try_current_driver,
};

type TestResult<T = ()> = Result<T, BaseError>;
type SimRuntime = CoreClusterRuntime<MockTiKvClient, MockCluster, MockCdcFeed>;

/// Deadline for cross-core TCP and CDC operations.
const TEST_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, PartialEq, Eq)]
enum Frame {
  Status(Vec<u8>),
  Error(Vec<u8>),
  Integer(i64),
  Bulk(Option<Vec<u8>>),
  Array(Vec<Frame>),
}

struct WiredCoreSpec<'a> {
  cluster: &'a MockCluster,
  keyspace_id: KeyspaceId,
  prefix: &'a str,
  node_id: u32,
  core_id: u32,
}

struct WiredCore {
  addr: SocketAddr,
  backend: Rc<ValkeyBackend<MockTiKvClient, MockCluster>>,
  cdc: ValkeyCdcHandle<MockTiKvClient, MockCluster>,
}

struct RangeFeed {
  inner: RuntimeCdcFeed<MockCdcFeed>,
}

impl CdcRowFeed for RangeFeed {
  async fn next_row_batch(&mut self) -> BaseResult<Option<CdcBatch>> {
    let batch = self.inner.next().await.map_err(BaseError::from)?;
    Ok(batch.map(|batch| {
      let row_li = batch
        .change_li
        .into_iter()
        .map(|change| CdcRow {
          key: change.key,
          value: change.value,
          commit_ts: change.commit_ts,
        })
        .collect();
      CdcBatch {
        resolved_ts: batch.resolved_ts,
        row_li,
      }
    }))
  }

  fn abort(&mut self) {
    self.inner.abort();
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

fn seeded_two_tenant_auth(spec: &WiredCoreSpec<'_>) -> Rc<ValkeyAuthPlane<MockTiKvClient>> {
  let store = TiKvTenantStore::new(MockTiKvClient::new(
    spec.cluster.clone(),
    KeyspaceCodec::new(spec.keyspace_id, spec.prefix),
  ));
  let auth = ValkeyAuth::with_tikv_node(16, store, spec.node_id, spec.core_id)
    .expect("valkey auth plane")
    .with_default_tenant("acme");
  auth
    .install_snapshot(tenant_snapshot(TenantId::new(1), "acme"))
    .expect("acme snapshot");
  auth
    .install_snapshot(tenant_snapshot(TenantId::new(2), "globex"))
    .expect("globex snapshot");
  Rc::new(auth)
}

fn spawn_wired_core(
  spec: &WiredCoreSpec<'_>,
  wake_mesh: ValkeyWakeMesh,
  stop: &Shutdown,
) -> TestResult<WiredCore> {
  let auth = seeded_two_tenant_auth(spec);
  let backend = ValkeyBackend::from_parts_with_pd(
    MockTiKvClient::new(
      spec.cluster.clone(),
      KeyspaceCodec::new(spec.keyspace_id, spec.prefix),
    ),
    spec.keyspace_id,
    spec.prefix,
    1_024,
    spec.cluster.clone(),
  );
  let (backend, server_mesh) = wake_mesh.bind_runtime(backend, stop);
  let (usage, _rx) = channel_pair(64);
  let control = MockTiKvClient::new(
    spec.cluster.clone(),
    KeyspaceCodec::new(spec.keyspace_id, spec.prefix),
  );
  let server = valkey_server(
    auth,
    Rc::clone(&backend),
    control,
    Rc::new(ActiveSessionTable::new()),
    usage,
    u64::from(spec.node_id),
  )
  .with_core_id(spec.core_id)
  .with_core_mesh(server_mesh);
  let cdc = server.cdc_handle();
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
  Ok(WiredCore { addr, backend, cdc })
}

fn spawn_db_map_cdc(
  runtime: Rc<SimRuntime>,
  cdc: ValkeyCdcHandle<MockTiKvClient, MockCluster>,
  stop: Shutdown,
  start_ts: u64,
) {
  spawn_local(async move {
    let (begin, end) = db_map_cdc_range();
    let Ok(feed) = runtime.open_key_range_cdc(EngineKind::Valkey, Tso::new(start_ts), begin, end)
    else {
      return;
    };
    let mut feed = RangeFeed { inner: feed };
    let mut resume_ts = Tso::new(start_ts);
    let _ = consume_cdc_row_feed(&mut feed, from_ref(&cdc), &stop, &mut resume_ts).await;
  });
}

async fn dial_tenant(addr: SocketAddr, tenant: &str) -> TestResult<(TcpStream, Vec<u8>)> {
  let mut stream = dial(addr).await?;
  let mut buf = Vec::new();
  let auth_arg = format!("default@{tenant}");
  let reply = call_tcp(&mut stream, &mut buf, &[b"AUTH", auth_arg.as_bytes(), b""]).await?;
  assert_eq!(reply, b"+OK\r\n");
  Ok((stream, buf))
}

#[hio::test]
async fn cross_core_blocking_isolates_tenant_db_flush_and_skips_dup_cdc() -> TestResult {
  let cluster = MockCluster::new();
  let cfg = AnyDbConfig {
    node_id: Some(55),
    ..AnyDbConfig::default()
  };
  let sim_rt: Rc<SimRuntime> = Rc::new(
    mock_cluster_runtime_with(&cfg, &[EngineKind::Valkey], cluster.clone())
      .await
      .map_err(|err| io_error(err.to_string()))?,
  );
  let codec = sim_rt
    .keyspace()
    .engine_codec(EngineKind::Valkey)
    .ok_or(BaseError::Protocol("valkey codec missing"))?
    .clone();
  let start_ts = sim_rt
    .keyspace()
    .engine(EngineKind::Valkey)
    .ok_or(BaseError::Protocol("valkey client missing"))?
    .tso()
    .await?;

  let wake = try_current_driver()
    .map(|driver| driver.local_wake())
    .expect("active hio driver");
  let pair_li = ring_li(2);
  let stop = Shutdown::new();
  let task0 = {
    let pair_li = pair_li.clone();
    let stop = stop.clone();
    let wake = wake.clone();
    spawn_local(async move { resolve_wake_mesh(wake, 0, 2, &pair_li, &stop).await })
  };
  let task1 = {
    let pair_li = pair_li.clone();
    let stop = stop.clone();
    spawn_local(async move { resolve_wake_mesh(wake, 1, 2, &pair_li, &stop).await })
  };
  let mesh0 = task0
    .await
    .map_err(io_error)?
    .map_err(|err| io_error(err.to_string()))?;
  let mesh1 = task1
    .await
    .map_err(io_error)?
    .map_err(|err| io_error(err.to_string()))?;

  let core0 = spawn_wired_core(
    &WiredCoreSpec {
      cluster: &cluster,
      keyspace_id: codec.id(),
      prefix: codec.name(),
      node_id: 55,
      core_id: 0,
    },
    mesh0,
    &stop,
  )?;
  let core1 = spawn_wired_core(
    &WiredCoreSpec {
      cluster: &cluster,
      keyspace_id: codec.id(),
      prefix: codec.name(),
      node_id: 55,
      core_id: 1,
    },
    mesh1,
    &stop,
  )?;
  spawn_db_map_cdc(
    Rc::clone(&sim_rt),
    core0.cdc.clone(),
    stop.clone(),
    start_ts,
  );
  spawn_db_map_cdc(
    Rc::clone(&sim_rt),
    core1.cdc.clone(),
    stop.clone(),
    start_ts,
  );

  // 1. CDC PubSub boundary: mesh-wired core 1 skips same-node core 0 row,
  //    delivers remote-node row once, and delivers cross-core mesh once.
  let mut pubsub_feed = RangeFeed {
    inner: sim_rt
      .open_key_range_cdc(
        EngineKind::Valkey,
        Tso::new(start_ts),
        DATA_CDC_RANGE_LI[0].0.to_vec(),
        DATA_CDC_RANGE_LI[0].1.to_vec(),
      )
      .map_err(|err| io_error(err.to_string()))?,
  };
  let mut sub = dial(core1.addr).await?;
  let mut sub_buf = Vec::new();
  send_tcp(&mut sub, &[b"SUBSCRIBE", b"ch:boundary"]).await?;
  let _ = recv_frame(&mut sub, &mut sub_buf).await?;

  let mut pub0 = dial(core0.addr).await?;
  let mut pub0_buf = Vec::new();
  let _ = call_tcp(
    &mut pub0,
    &mut pub0_buf,
    &[b"PUBLISH", b"ch:boundary", b"mesh-one"],
  )
  .await?;
  let first_msg = timeout(TEST_TIMEOUT, recv_frame(&mut sub, &mut sub_buf))
    .await
    .map_err(|_| io_error("mesh pubsub timeout"))??;
  assert!(first_msg.windows(8).any(|win| win == b"mesh-one"));

  let dup_batch = loop {
    let batch = timeout(TEST_TIMEOUT, pubsub_feed.next_row_batch())
      .await
      .map_err(|_| io_error("pubsub cdc feed timeout"))??
      .ok_or_else(|| io_error("pubsub cdc feed closed"))?;
    if !batch.row_li.is_empty() {
      break batch;
    }
  };
  let row_key = dup_batch.row_li[0].key.clone();
  assert_eq!(
    apply_cdc_batch(from_ref(&core1.cdc), &dup_batch)?,
    0,
    "mesh-wired sibling core must skip same-node SYS_VALKEY_PUBSUB CDC row"
  );
  let remote_batch = CdcBatch {
    resolved_ts: Tso::new(start_ts + 2),
    row_li: vec![CdcRow {
      key: row_key,
      value: Some(encode_pubsub_value(99, 0, b"remote-one")),
      commit_ts: Tso::new(start_ts + 2),
    }],
  };
  assert_eq!(
    apply_cdc_batch(from_ref(&core1.cdc), &remote_batch)?,
    1,
    "remote-node SYS_VALKEY_PUBSUB row must still deliver once via CDC"
  );
  let second_msg = timeout(TEST_TIMEOUT, recv_frame(&mut sub, &mut sub_buf))
    .await
    .map_err(|_| io_error("remote cdc pubsub timeout"))??;
  assert!(second_msg.windows(10).any(|win| win == b"remote-one"));
  drop(sub);
  let mut probe1 = dial(core1.addr).await?;
  let mut probe1_buf = Vec::new();
  let mut cleared_sub = false;
  for _ in 0..50 {
    let numsub = call_tcp(
      &mut probe1,
      &mut probe1_buf,
      &[b"PUBSUB", b"NUMSUB", b"ch:boundary"],
    )
    .await?;
    if decode_one(&numsub)
      == Frame::Array(vec![
        Frame::Bulk(Some(b"ch:boundary".to_vec())),
        Frame::Integer(0),
      ])
    {
      cleared_sub = true;
      break;
    }
    sleep(Duration::from_millis(10)).await;
  }
  assert!(
    cleared_sub,
    "disconnecting a subscriber must clear PubSubHub registrations"
  );

  // 2. Cross-tenant same-key isolation: acme blocks on core 0 while globex
  //    pushes the same key on core 1; acme must not wake or see globex's item.
  let (mut acme0, mut acme0_buf) = dial_tenant(core0.addr, "acme").await?;
  let (mut acme1, mut acme1_buf) = dial_tenant(core1.addr, "acme").await?;
  let (mut globex1, mut globex1_buf) = dial_tenant(core1.addr, "globex").await?;

  send_tcp(&mut acme0, &[b"BLPOP", b"shared:q", b"5"]).await?;
  sleep(Duration::from_millis(30)).await;
  assert_eq!(
    call_tcp(
      &mut globex1,
      &mut globex1_buf,
      &[b"RPUSH", b"shared:q", b"globex-item"]
    )
    .await?,
    b":1\r\n"
  );
  sleep(Duration::from_millis(40)).await;
  assert_eq!(
    core0.backend.blocked_scope_li().len(),
    1,
    "cross-tenant push must leave acme waiter parked"
  );
  assert_eq!(
    call_tcp(
      &mut acme1,
      &mut acme1_buf,
      &[b"RPUSH", b"shared:q", b"acme-item"]
    )
    .await?,
    b":1\r\n"
  );
  let pop = timeout(TEST_TIMEOUT, recv_frame(&mut acme0, &mut acme0_buf))
    .await
    .map_err(|_| io_error("cross-core acme wake timeout"))??;
  assert_eq!(
    decode_one(&pop),
    Frame::Array(vec![
      Frame::Bulk(Some(b"shared:q".to_vec())),
      Frame::Bulk(Some(b"acme-item".to_vec())),
    ])
  );

  // 3. Same-tenant cross-DB isolation: DB 2 reader on core 0 vs DB 3 writer on core 1.
  assert_eq!(
    call_tcp(&mut acme0, &mut acme0_buf, &[b"SELECT", b"2"]).await?,
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut acme1, &mut acme1_buf, &[b"SELECT", b"3"]).await?,
    b"+OK\r\n"
  );
  send_tcp(&mut acme0, &[b"BLPOP", b"db:q", b"5"]).await?;
  sleep(Duration::from_millis(30)).await;
  assert_eq!(
    call_tcp(
      &mut acme1,
      &mut acme1_buf,
      &[b"RPUSH", b"db:q", b"wrong-db"]
    )
    .await?,
    b":1\r\n"
  );
  sleep(Duration::from_millis(40)).await;
  assert_eq!(
    core0.backend.blocked_scope_li().len(),
    1,
    "different logical DB push must not wake DB 2 waiter"
  );
  assert_eq!(
    call_tcp(&mut acme1, &mut acme1_buf, &[b"SELECT", b"2"]).await?,
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(
      &mut acme1,
      &mut acme1_buf,
      &[b"RPUSH", b"db:q", b"right-db"]
    )
    .await?,
    b":1\r\n"
  );
  let db_pop = timeout(TEST_TIMEOUT, recv_frame(&mut acme0, &mut acme0_buf))
    .await
    .map_err(|_| io_error("same-DB cross-core wake timeout"))??;
  assert_eq!(
    decode_one(&db_pop),
    Frame::Array(vec![
      Frame::Bulk(Some(b"db:q".to_vec())),
      Frame::Bulk(Some(b"right-db".to_vec())),
    ])
  );

  // 4. FLUSHDB generation switch across cores: DB 2 waiter on core 0 rebinds
  //    via DB_MAP CDC when core 1 flushes DB 2, then receives the new generation.
  send_tcp(&mut acme0, &[b"BLPOP", b"gen:q", b"5"]).await?;
  sleep(Duration::from_millis(30)).await;
  assert_eq!(
    call_tcp(&mut acme1, &mut acme1_buf, &[b"FLUSHDB"]).await?,
    b"+OK\r\n"
  );
  sleep(Duration::from_millis(30)).await;
  assert_eq!(
    call_tcp(
      &mut acme1,
      &mut acme1_buf,
      &[b"RPUSH", b"gen:q", b"new-gen"]
    )
    .await?,
    b":1\r\n"
  );
  let gen_pop = timeout(TEST_TIMEOUT, recv_frame(&mut acme0, &mut acme0_buf))
    .await
    .map_err(|_| io_error("FLUSHDB generation rebind wake timeout"))??;
  assert_eq!(
    decode_one(&gen_pop),
    Frame::Array(vec![
      Frame::Bulk(Some(b"gen:q".to_vec())),
      Frame::Bulk(Some(b"new-gen".to_vec())),
    ])
  );

  // 5. Timeout and kill cleanup: zero residual blocked registrations.
  let timeout_pop = call_tcp(&mut acme0, &mut acme0_buf, &[b"BLPOP", b"empty:q", b"0.03"]).await?;
  assert_eq!(decode_one(&timeout_pop), Frame::Bulk(None));
  assert!(core0.backend.blocked_scope_li().is_empty());

  let client_id_frame = call_tcp(&mut acme0, &mut acme0_buf, &[b"CLIENT", b"ID"]).await?;
  let Frame::Integer(blocked_id) = decode_one(&client_id_frame) else {
    panic!("CLIENT ID must return integer");
  };
  send_tcp(&mut acme0, &[b"BLPOP", b"drop:q", b"5"]).await?;
  sleep(Duration::from_millis(20)).await;
  assert_eq!(core0.backend.blocked_scope_li().len(), 1);
  let mut killer0 = dial(core0.addr).await?;
  let mut killer0_buf = Vec::new();
  let killed = call_tcp(
    &mut killer0,
    &mut killer0_buf,
    &[b"CLIENT", b"KILL", b"ID", blocked_id.to_string().as_bytes()],
  )
  .await?;
  assert_eq!(decode_one(&killed), Frame::Integer(1));
  drop(acme0);
  for _ in 0..50 {
    if core0.backend.blocked_scope_li().is_empty() {
      break;
    }
    sleep(Duration::from_millis(10)).await;
  }
  assert!(
    core0.backend.blocked_scope_li().is_empty(),
    "killing a blocked client must leave no residual blocked scope"
  );
  assert!(core1.backend.blocked_scope_li().is_empty());

  // 6. Idle mesh performs zero background polling.
  let tso_before = cluster.tso_batch_cnt();
  sleep(Duration::from_millis(120)).await;
  assert_eq!(
    cluster.tso_batch_cnt(),
    tso_before,
    "idle wired cores must not poll or consume TSO batches"
  );

  stop.trigger();
  Ok(())
}
