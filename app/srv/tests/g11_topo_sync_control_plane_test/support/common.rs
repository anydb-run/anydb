//! Shared fixtures for `G11`/`IF280` control-plane tests.

#[path = "witness_mock.rs"]
mod witness_mock;

use core::{cell::Cell, future::Future, time::Duration};
use std::{
  env,
  error::Error,
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_server::PeerObjClient;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStorageStats,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, ReadPage, ReadPageReq, StreamGetReq, StreamPutInit,
  UnsupportedPinned,
};
use anydb_spi_type::{EngineId, Epoch, NetClass, NodeEndpoint, PlaneMask};
use anydb_srv::{
  config::{DaemonCfg, FileCfg, build_cfg, configure_cmd},
  role::{CompiledRoleMask, NodeRole, ResolvedRoles, validate_node_roles},
};
use clap_args::clap::Command;
use hio::{PlatDriver, current_net_core};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainConn, PlainEndpoint, PlainMode};
use hio_rpc::{MultiPathRpcClient, PathMeta, PlaneMask as RpcPlaneMask, RpcClient};
pub(crate) use witness_mock::{LeaseState, spawn_witness_mock};

/// Deadline applied to control-plane steps shared by the `G11`/`IF280` tests.
pub(crate) const TIMEOUT: Duration = Duration::from_secs(6);

/// Test return type shared by the `G11`/`IF280` integration tests.
pub(crate) type TestRes = Result<(), Box<dyn Error>>;

/// Builds a single-path `BULK` remote client targeting `drive_id` over `rpc`.
pub(crate) fn bulk_peer<S>(
  rpc: RpcClient<PlatDriver>,
  drive_id: u16,
  timeout: Duration,
) -> PeerObjClient<PlatDriver, S> {
  let conn = rpc.as_conn_client().conn().clone();
  let addr = conn.peer_addr();
  let mp = Rc::new(MultiPathRpcClient::<PlainConn<PlatDriver>>::with_default());
  let meta = PathMeta::new(addr).with_planes(RpcPlaneMask::BULK);
  mp.add_path(meta, conn.clone())
    .expect("single bulk path fits");
  PeerObjClient::remote_conn_drive_multipath(mp, vec![(addr, conn)], drive_id, timeout)
    .expect("bulk client exposes one path")
}

thread_local! {
  static DIR_SEQ: Cell<u64> = const { Cell::new(0) };
}

pub(crate) struct TempDir(PathBuf);

impl TempDir {
  pub(crate) fn new(tag: &str) -> Result<Self, Box<dyn Error>> {
    let seq = DIR_SEQ.with(|c| {
      let next = c.get() + 1;
      c.set(next);
      next
    });
    let nonce = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let path = env::temp_dir().join(format!(
      "anydb-g11-topo-ctrl-{tag}-{}-{seq}-{nonce}",
      process::id()
    ));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path)?;
    Ok(Self(path))
  }

  pub(crate) fn path(&self) -> &Path {
    &self.0
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

pub(crate) fn v4_loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

pub(crate) fn free_tcp_addr() -> Result<SocketAddr, Box<dyn Error>> {
  let listener = TcpListener::bind("127.0.0.1:0")?;
  Ok(listener.local_addr()?)
}

pub(crate) fn free_peer_block(ip: IpAddr) -> Result<SocketAddr, Box<dyn Error>> {
  for _ in 0..64 {
    if let Ok(u0) = UdpSocket::bind(SocketAddr::new(ip, 0)) {
      let base = u0.local_addr()?.port();
      if base < 65_000
        && let Ok(u1) = UdpSocket::bind(SocketAddr::new(ip, base + 1))
        && let Ok(u2) = UdpSocket::bind(SocketAddr::new(ip, base + 2))
      {
        drop((u0, u1, u2));
        return Ok(SocketAddr::new(ip, base));
      }
    }
  }
  Err("failed to allocate 3 consecutive UDP ports".into())
}

pub(crate) fn server_ep(
  addr: SocketAddr,
  route: u8,
) -> Result<PlainEndpoint<PlatDriver>, Box<dyn Error>> {
  Ok(PlainEndpoint::bind(
    current_net_core(),
    addr,
    PlainCfg::new(DcidRoute::new(0, route)).with_mode(PlainMode::Crc32c),
  )?)
}

pub(crate) fn ep(
  addr: SocketAddr,
  plane: PlaneMask,
  nic_group: u8,
  weight: u16,
) -> Result<NodeEndpoint, Box<dyn Error>> {
  Ok(NodeEndpoint::new(
    addr,
    NetClass::Private,
    plane,
    nic_group,
    weight,
  )?)
}

pub(crate) fn base_kv_cfg(
  dir: &Path,
  node_id: u32,
  peer_listen: SocketAddr,
  consensus_peer_li: Vec<(u32, SocketAddr)>,
  obj_peer: SocketAddr,
) -> Result<(DaemonCfg, ResolvedRoles), Box<dyn Error>> {
  let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let mut cfg = build_cfg(&matches, FileCfg::default())?;
  cfg.admin_listen = free_tcp_addr()?;
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.engine.shared.node_id = Some(node_id);
  cfg.node.enabled_role_li = vec![NodeRole::Kv];
  cfg.node.peer_listen = Some(peer_listen);
  cfg.node.consensus_peer_li = consensus_peer_li;
  cfg.node.obj_peer_li = vec![obj_peer];
  cfg.node.shard_count = Some(4);
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
  Ok((cfg, roles))
}

#[derive(Clone)]
pub(crate) struct IdentMemObj {
  inner: MemObjStore,
  id: [u8; 16],
}

impl IdentMemObj {
  pub(crate) fn new(id: [u8; 16]) -> Self {
    Self {
      inner: MemObjStore::new(),
      id,
    }
  }
}

impl ObjStore for IdentMemObj {
  fn put(
    &self,
    key: &ObjKey,
    data: &[u8],
    cond: PutCond,
  ) -> impl Future<Output = ObjResult<ObjMeta>> {
    self.inner.put(key, data, cond)
  }

  fn get(&self, key: &ObjKey) -> impl Future<Output = ObjResult<ObjData>> {
    self.inner.get(key)
  }

  fn range_read(&self, key: &ObjKey, range: RangeSpec) -> impl Future<Output = ObjResult<Vec<u8>>> {
    self.inner.range_read(key, range)
  }

  fn head(&self, key: &ObjKey) -> impl Future<Output = ObjResult<ObjMeta>> {
    self.inner.head(key)
  }

  fn delete(&self, key: &ObjKey, cond: DeleteCond) -> impl Future<Output = ObjResult<bool>> {
    self.inner.delete(key, cond)
  }

  fn list_page(&self, req: &ListPageReq) -> impl Future<Output = ObjResult<ListPage>> {
    self.inner.list_page(req)
  }

  fn read_page(&self, req: ReadPageReq<'_>) -> impl Future<Output = ObjResult<ReadPage>> {
    self.inner.read_page(req)
  }

  fn fence_epoch(&self, scope: &str, epoch: Epoch) -> impl Future<Output = ObjResult<Epoch>> {
    self.inner.fence_epoch(scope, epoch)
  }

  fn cluster_identity(&self) -> Option<[u8; 16]> {
    Some(self.id)
  }

  fn storage_stats(&self) -> ObjStorageStats {
    self.inner.storage_stats()
  }
}

impl ObjStreamStore for IdentMemObj {
  type PinnedFile = UnsupportedPinned;

  fn put_stream<F, Fut>(
    &self,
    init: StreamPutInit,
    next_chunk: F,
  ) -> impl Future<Output = ObjResult<ObjMeta>>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk)
  }

  fn get_stream<F, Fut>(
    &self,
    req: StreamGetReq,
    on_chunk: F,
  ) -> impl Future<Output = ObjResult<u64>>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk)
  }
}
