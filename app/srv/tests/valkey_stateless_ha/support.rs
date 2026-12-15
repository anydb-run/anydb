//! Shared fixtures and the production-shaped CDC consumer of the HA suite.

use core::{
  fmt::Display,
  future::{Future, poll_fn},
  pin::pin,
  slice, str,
  task::Poll,
  time::Duration,
};
use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb::{AnyDbConfig, CoreClusterRuntime, RuntimeCdcFeed};
use anydb_base::{
  AuthCredential, EngineKind, Error as BaseError, Result as BaseResult, RoleId, RoleScope,
  TenantId, TimeoutCeiling, Tso,
};
use anydb_kv::KvClient;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_net::{CoreServer, ListenerCfg, NetListener, Shutdown};
use anydb_runtime_mock::{MockCdcFeed, mock_cluster_runtime_with};
use anydb_tenant::{EnabledEngineSet, EngineAllocation, TenantMeta, TenantRole, TenantSnapshot};
use anydb_valkey_server::{
  ActiveSessionTable, CdcBatch, CdcRow, CdcRowFeed, DATA_CDC_RANGE_LI, NoopWake, PhysScope,
  ValkeyAuth, ValkeyBackend, ValkeyCdcHandle, ValkeyServer, consume_cdc_row_feed, core_cfg,
  meta_cdc_range, meta_codec::decode_cancel_signal_tail,
};
use hio::{
  Either,
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  current_net_core, select, spawn_local,
  tcp::TcpStream,
  time::sleep,
};

pub type TestResult<T = ()> = Result<T, BaseError>;
/// Deterministic simulator runtime shared by every peer of one node.
type SimRuntime = CoreClusterRuntime<MockTiKvClient, MockCluster, MockCdcFeed>;
/// One running peer listener plus its CDC-driven state handle.
pub struct Peer {
  pub addr: SocketAddr,
  pub stop: Shutdown,
  pub cdc: ValkeyCdcHandle<MockTiKvClient, MockCluster>,
}
/// Minimal RESP reply used by the assertions of this suite.
#[derive(Debug, PartialEq, Eq)]
pub enum Frame {
  Status(Vec<u8>),
  Error(Vec<u8>),
  Integer(i64),
  Bulk(Option<Vec<u8>>),
  Array(Vec<Frame>),
}
pub fn encode_command(arg_li: &[&[u8]]) -> Vec<u8> {
  let mut out = format!("*{}\r\n", arg_li.len()).into_bytes();
  for arg in arg_li {
    out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
    out.extend_from_slice(arg);
    out.extend_from_slice(b"\r\n");
  }
  out
}
pub fn parse_frame(raw: &[u8]) -> Option<(Frame, usize)> {
  let tag = *raw.first()?;
  if matches!(tag, b'+' | b'-' | b':') {
    let end = raw.windows(2).position(|pair| pair == b"\r\n")?;
    let line = raw.get(1..end)?;
    let frame = match tag {
      b'+' => Frame::Status(line.to_vec()),
      b'-' => Frame::Error(line.to_vec()),
      _ => Frame::Integer(str::from_utf8(line).ok()?.parse().ok()?),
    };
    return Some((frame, end + 2));
  }
  if tag == b'$' {
    let end = raw.windows(2).position(|pair| pair == b"\r\n")?;
    let len: i64 = str::from_utf8(raw.get(1..end)?).ok()?.parse().ok()?;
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
    let cnt: i64 = str::from_utf8(raw.get(1..end)?).ok()?.parse().ok()?;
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
pub fn decode_one(raw: &[u8]) -> Frame {
  let (frame, width) = parse_frame(raw).expect("complete resp frame");
  assert_eq!(width, raw.len(), "one reply per call");
  frame
}
/// Maps one hio transport failure onto the suite error.
pub fn io_error(err: impl Display) -> BaseError {
  BaseError::Io(io::Error::other(err.to_string()))
}

/// Drives two futures to completion while interleaving their await points.
///
/// The deterministic runtime never runs two spawned peers in lock step, so a
/// concurrency test joins the two command futures itself.
pub async fn join2<A: Future, B: Future>(a: A, b: B) -> (A::Output, B::Output) {
  let mut a = pin!(a);
  let mut b = pin!(b);
  let mut a_out = None;
  let mut b_out = None;
  poll_fn(|cx| {
    if a_out.is_none()
      && let Poll::Ready(value) = a.as_mut().poll(cx)
    {
      a_out = Some(value);
    }
    if b_out.is_none()
      && let Poll::Ready(value) = b.as_mut().poll(cx)
    {
      b_out = Some(value);
    }
    if a_out.is_some() && b_out.is_some() {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  })
  .await;
  (
    a_out.expect("first joined future completed"),
    b_out.expect("second joined future completed"),
  )
}
pub async fn recv_frame(stream: &mut TcpStream, buf: &mut Vec<u8>) -> TestResult<Vec<u8>> {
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
pub async fn call_tcp(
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
/// Sends one command without waiting for its reply.
pub async fn send_tcp(stream: &mut TcpStream, arg_li: &[&[u8]]) -> TestResult {
  stream
    .write_all(encode_command(arg_li))
    .await
    .0
    .map_err(io_error)?;
  stream.flush().await.map_err(io_error)
}
/// Connects one client to `addr`.
pub async fn dial(addr: SocketAddr) -> TestResult<TcpStream> {
  TcpStream::connect(current_net_core(), addr)
    .await
    .map_err(io_error)
}
/// Builds one tenant snapshot with the given id, name and optional password.
pub fn tenant_snapshot(tenant_id: TenantId, name: &str, password: Option<&str>) -> TenantSnapshot {
  let mut enabled = EnabledEngineSet::NONE;
  enabled.insert(EngineKind::Valkey);
  let credential = match password {
    Some(pw) => AuthCredential::ValkeySha256(anydb_valkey_server::sha256(pw.as_bytes())),
    None => AuthCredential::None,
  };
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
      credential,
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
/// Control-plane filter of the daemon's system feed.
pub fn is_control_change(node_id: u64, key: &[u8]) -> bool {
  decode_cancel_signal_tail(node_id, key).is_ok()
    || anydb_tenant::parse_acl_doc_key(key)
      .is_some_and(|(_, engine, ..)| engine == EngineKind::Valkey)
}
/// Adapter from one mock runtime feed to the shared consumer contract.
struct TestFeed {
  inner: RuntimeCdcFeed<MockCdcFeed>,
  sys: bool,
  node_id: u64,
}
impl CdcRowFeed for TestFeed {
  fn next_row_batch(&mut self) -> impl Future<Output = BaseResult<Option<CdcBatch>>> {
    let sys = self.sys;
    let node_id = self.node_id;
    async move {
      let batch = self.inner.next().await.map_err(BaseError::from)?;
      Ok(batch.map(|batch| {
        let row_li = batch
          .change_li
          .into_iter()
          .filter(|change| !sys || is_control_change(node_id, &change.key))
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
  }
  fn abort(&mut self) {
    self.inner.abort();
  }
}
/// Precise feed family of one peer.
#[derive(Debug, Clone, Copy)]
enum Scope {
  Sys,
  Pubsub,
  Script,
  Func,
  Meta {
    tenant_id: TenantId,
    scope: PhysScope,
  },
}
fn open_feed(
  runtime: &SimRuntime,
  scope: Scope,
  start_ts: u64,
) -> anydb::Result<RuntimeCdcFeed<MockCdcFeed>> {
  match scope {
    Scope::Sys => runtime.open_sys_meta_cdc(Tso::new(start_ts)),
    Scope::Pubsub => runtime.open_key_range_cdc(
      EngineKind::Valkey,
      Tso::new(start_ts),
      DATA_CDC_RANGE_LI[0].0.to_vec(),
      DATA_CDC_RANGE_LI[0].1.to_vec(),
    ),
    Scope::Script => runtime.open_key_range_cdc(
      EngineKind::Valkey,
      Tso::new(start_ts),
      DATA_CDC_RANGE_LI[1].0.to_vec(),
      DATA_CDC_RANGE_LI[1].1.to_vec(),
    ),
    Scope::Func => runtime.open_key_range_cdc(
      EngineKind::Valkey,
      Tso::new(start_ts),
      DATA_CDC_RANGE_LI[2].0.to_vec(),
      DATA_CDC_RANGE_LI[2].1.to_vec(),
    ),
    Scope::Meta { tenant_id, scope } => {
      let (begin, end) = meta_cdc_range(tenant_id, scope);
      runtime.open_key_range_cdc(EngineKind::Valkey, Tso::new(start_ts), begin, end)
    }
  }
}
/// Runs one feed until shutdown.
fn spawn_feed(
  runtime: Rc<SimRuntime>,
  scope: Scope,
  cdc: ValkeyCdcHandle<MockTiKvClient, MockCluster>,
  stop: Shutdown,
  start_ts: u64,
) {
  spawn_local(async move {
    let Ok(feed) = open_feed(&runtime, scope, start_ts) else {
      return;
    };
    let mut feed = TestFeed {
      inner: feed,
      sys: matches!(scope, Scope::Sys),
      node_id: cdc.node_id(),
    };
    let mut resume_ts = Tso::new(start_ts);
    let _ = consume_cdc_row_feed(&mut feed, slice::from_ref(&cdc), &stop, &mut resume_ts).await;
  });
}
/// Runs the production-shaped consumer of one peer.
fn spawn_consumer(
  runtime: Rc<SimRuntime>,
  cdc: ValkeyCdcHandle<MockTiKvClient, MockCluster>,
  stop: Shutdown,
  start_ts: u64,
) {
  spawn_feed(
    Rc::clone(&runtime),
    Scope::Sys,
    cdc.clone(),
    stop.clone(),
    start_ts,
  );
  spawn_feed(
    Rc::clone(&runtime),
    Scope::Pubsub,
    cdc.clone(),
    stop.clone(),
    start_ts,
  );
  spawn_feed(
    Rc::clone(&runtime),
    Scope::Script,
    cdc.clone(),
    stop.clone(),
    start_ts,
  );
  spawn_feed(
    Rc::clone(&runtime),
    Scope::Func,
    cdc.clone(),
    stop.clone(),
    start_ts,
  );
  spawn_local(async move {
    let mut opened_li: Vec<(TenantId, PhysScope)> = Vec::new();
    loop {
      for (tenant_id, scope) in cdc.blocked_scope_li() {
        if !opened_li
          .iter()
          .any(|(held_tid, held_scope)| *held_tid == tenant_id && *held_scope == scope)
        {
          opened_li.push((tenant_id, scope));
          spawn_feed(
            Rc::clone(&runtime),
            Scope::Meta { tenant_id, scope },
            cdc.clone(),
            stop.clone(),
            start_ts,
          );
        }
      }
      if let Either::Left(()) = select(stop.wait(), sleep(Duration::from_millis(50))).await {
        return;
      }
    }
  });
}
/// Builds one peer server over `cluster` without starting its listener.
pub async fn build_peer(
  cluster: &MockCluster,
  node_id: u64,
  core_id: u32,
) -> TestResult<(
  ValkeyServer<MockTiKvClient, NoopWake, MockCluster>,
  Rc<SimRuntime>,
  u64,
)> {
  let cfg = AnyDbConfig {
    node_id: Some(u32::try_from(node_id).unwrap_or(1)),
    ..AnyDbConfig::default()
  };
  let runtime = Rc::new(
    mock_cluster_runtime_with(&cfg, &[EngineKind::Valkey], cluster.clone())
      .await
      .map_err(|err| BaseError::Io(io::Error::other(err.to_string())))?,
  );
  let store = runtime.sys_tenant_store().map_err(io_error)?;
  let client = runtime
    .keyspace()
    .engine(EngineKind::Valkey)
    .ok_or(BaseError::Protocol("valkey data client missing"))?
    .clone();
  let codec = runtime
    .keyspace()
    .engine_codec(EngineKind::Valkey)
    .ok_or(BaseError::Protocol("valkey codec missing"))?
    .clone();
  let auth = ValkeyAuth::with_tikv_node(16, store, u32::try_from(node_id).unwrap_or(1), core_id)
    .map_err(BaseError::from)?
    .with_default_tenant("anydb");
  auth
    .install_snapshot(tenant_snapshot(TenantId::new(1), "anydb", None))
    .map_err(BaseError::from)?;
  auth
    .install_snapshot(tenant_snapshot(TenantId::new(2), "other", None))
    .map_err(BaseError::from)?;
  // The second tenant only exists to prove a cross-tenant kill is rejected.
  let backend = Rc::new(ValkeyBackend::from_parts_with_pd(
    client,
    codec.id(),
    codec.name(),
    1_024,
    cluster.clone(),
  ));
  let start_ts = runtime
    .keyspace()
    .engine(EngineKind::Valkey)
    .ok_or(BaseError::Protocol("valkey data client missing"))?
    .tso()
    .await
    .map_err(BaseError::from)?;
  let server = ValkeyServer::with_backend(Rc::new(auth), backend)
    .with_control_client(runtime.keyspace().sys().clone())
    .with_shared_active_table(Rc::new(ActiveSessionTable::new()))
    .with_node_id(node_id)
    .with_core_id(core_id);
  Ok((server, runtime, start_ts))
}
/// Starts one built peer listener without its CDC consumer.
///
/// The isolated peer keeps the handle, so a test can simulate a broken feed
/// and drive `mark_resync` by hand.
pub fn spawn_peer_isolated(
  server: ValkeyServer<MockTiKvClient, NoopWake, MockCluster>,
) -> TestResult<Peer> {
  let core = current_net_core();
  let listener = NetListener::bind_tcp(core, (Ipv4Addr::LOCALHOST, 0), ListenerCfg::default())
    .map_err(|err| BaseError::Io(io::Error::other(err.to_string())))?;
  let addr = listener
    .tcp_addr()
    .map_err(|err| BaseError::Io(io::Error::other(err.to_string())))?;
  let stop = Shutdown::new();
  let cdc = server.cdc_handle();
  let hook = server.hook();
  let mut cfg = core_cfg();
  cfg.idle_park_delay = Duration::from_secs(5);
  let core_srv = CoreServer::build(listener, server, hook, cfg, stop.clone())
    .map_err(|err| BaseError::Io(io::Error::other(err.to_string())))?;
  spawn_local(async move {
    let _ = core_srv.run().await;
  });
  Ok(Peer { addr, stop, cdc })
}

/// Starts one built peer listener and its CDC consumer.
pub fn spawn_peer(
  server: ValkeyServer<MockTiKvClient, NoopWake, MockCluster>,
  runtime: Rc<SimRuntime>,
  start_ts: u64,
) -> TestResult<Peer> {
  let peer = spawn_peer_isolated(server)?;
  spawn_consumer(
    Rc::clone(&runtime),
    peer.cdc.clone(),
    peer.stop.clone(),
    start_ts,
  );
  Ok(peer)
}
/// Builds and starts one peer.
pub async fn spawn_node(cluster: &MockCluster, node_id: u64, core_id: u32) -> TestResult<Peer> {
  let (server, runtime, start_ts) = build_peer(cluster, node_id, core_id).await?;
  spawn_peer(server, runtime, start_ts)
}
/// Encodes one `FUNCTION RESTORE` payload record.
pub fn function_restore_payload(src: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(src.len() + 4);
  out.extend_from_slice(
    &u32::try_from(src.len())
      .expect("library fits u32")
      .to_be_bytes(),
  );
  out.extend_from_slice(src);
  out
}
