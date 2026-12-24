//! Asynchronous `hio` compaction worker loop, `ObjStore` RPC client, and drain lifecycle.

use core::time::Duration;
use std::{
  fs, io,
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
  process,
  rc::Rc,
};

use anydb_kv_compact_worker::{LoopCfg, discover_scope_li, run_worker_loop};
use anydb_obj_server::PeerObjClient;
use anydb_spi_compact::{CompactErr, CompactResult};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::Epoch;
use hio::{
  PlatDriver, current_net_core,
  signal::{ControlEvent, open_control},
  time::timeout,
};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainConn, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use log::info;
use thiserror::Error;

use crate::config::CompactCfg;

const PROBE_PREFIX: &str = "compactions/";

/// Exit reason returned by the compaction service loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunExit {
  /// Clean shutdown requested via `SIGINT` or `SIGTERM`.
  Shutdown,
  /// Graceful reload requested via `SIGHUP` after draining active jobs and releasing leases.
  Reload,
}

/// Runtime errors returned during startup or service execution.
#[derive(Debug, Error)]
pub enum WorkerErr {
  /// Local work directory creation failed.
  #[error("failed to prepare work_dir {path}: {source}")]
  WorkDir {
    /// Target work directory path.
    path: String,
    /// Underlying filesystem error.
    source: io::Error,
  },
  /// No configured cluster seed accepted QUIC RPC connection or answered `ObjStore` probe.
  #[error("object store unreachable across all configured seeds: {0}")]
  ObjUnreachable(Box<str>),
  /// Failed to arm OS signal watchers or runtime hooks.
  #[error("signal watcher initialization failed: {0}")]
  Signal(#[from] hio::IoError),
  /// Compaction worker loop or graceful lease release failed.
  #[error("compaction worker loop failed: {0}")]
  Compact(#[from] CompactErr),
}

/// Placeholder local `ObjStore` type required by [`PeerObjClient::remote`].
#[derive(Debug, Clone, Copy, Default)]
pub struct RemoteOnlyObj;

impl ObjStore for RemoteOnlyObj {
  async fn put(&self, _key: &ObjKey, _data: &[u8], _cond: PutCond) -> ObjResult<ObjMeta> {
    Err(ObjErr::InvalidKey)
  }

  async fn get(&self, _key: &ObjKey) -> ObjResult<ObjData> {
    Err(ObjErr::InvalidKey)
  }

  async fn range_read(&self, _key: &ObjKey, _range: RangeSpec) -> ObjResult<Vec<u8>> {
    Err(ObjErr::InvalidKey)
  }

  async fn head(&self, _key: &ObjKey) -> ObjResult<ObjMeta> {
    Err(ObjErr::InvalidKey)
  }

  async fn delete(&self, _key: &ObjKey) -> ObjResult<bool> {
    Err(ObjErr::InvalidKey)
  }

  async fn list_page(&self, _req: &ListPageReq) -> ObjResult<ListPage> {
    Err(ObjErr::InvalidKey)
  }

  async fn fence_epoch(&self, _scope: &str, _epoch: Epoch) -> ObjResult<Epoch> {
    Err(ObjErr::InvalidKey)
  }
}

/// Single-core `Rc` handle forwarding `ObjStore` calls to a shared client instance.
pub struct SharedObj<O>(pub Rc<O>);

impl<O> Clone for SharedObj<O> {
  fn clone(&self) -> Self {
    Self(Rc::clone(&self.0))
  }
}

impl<O: ObjStore> ObjStore for SharedObj<O> {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.0.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.0.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.0.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.0.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.0.delete(key).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.0.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.0.fence_epoch(scope, epoch).await
  }
}

/// Connected QUIC object-storage client plus live endpoint guard.
pub struct ObjClientHandle {
  _ep: PlainEndpoint<PlatDriver>,
  _conn: PlainConn<PlatDriver>,
  client: SharedObj<PeerObjClient<PlatDriver, RemoteOnlyObj>>,
  seed: SocketAddr,
}

impl ObjClientHandle {
  /// Clones the lightweight `ObjStore` handle sharing the underlying QUIC RPC connection.
  pub fn store(&self) -> SharedObj<PeerObjClient<PlatDriver, RemoteOnlyObj>> {
    self.client.clone()
  }

  /// Returns the cluster seed address that answered the startup readiness probe.
  pub const fn connected_seed(&self) -> SocketAddr {
    self.seed
  }
}

fn fnv_client_tag(node_id: &str, seed_idx: usize) -> u32 {
  let mut hash = 0x811C_9DC5_u32;
  for byte in node_id.as_bytes() {
    hash ^= u32::from(*byte);
    hash = hash.wrapping_mul(0x0100_0193);
  }
  hash ^= process::id();
  hash = hash.wrapping_mul(0x0100_0193);
  hash ^ (seed_idx as u32)
}

/// Selects a local UDP bind address matching `seed`'s IP family and reachability.
pub fn local_bind_for_seed(peer_listen: SocketAddr, seed: SocketAddr) -> SocketAddr {
  let ip = match (peer_listen.ip(), seed.ip()) {
    (IpAddr::V4(v4), IpAddr::V4(s4)) if !v4.is_loopback() || s4.is_loopback() => IpAddr::V4(v4),
    (IpAddr::V6(v6), IpAddr::V6(s6)) if !v6.is_loopback() || s6.is_loopback() => IpAddr::V6(v6),
    (_, IpAddr::V4(_)) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
    (_, IpAddr::V6(_)) => IpAddr::V6(Ipv6Addr::UNSPECIFIED),
  };
  SocketAddr::new(ip, 0)
}

/// Connects to the first reachable `ObjRpcServer` in `cfg.seed_li` and verifies readiness with a real RPC probe.
pub async fn connect_and_probe_obj(cfg: &CompactCfg) -> Result<ObjClientHandle, WorkerErr> {
  let net = current_net_core();
  let probe_dur = Duration::from_millis(cfg.lease_timeout_ms.clamp(1_000, 3_000));
  let rpc_timeout = Duration::from_millis(cfg.lease_timeout_ms.max(2_000));
  let mut last_err = String::from("no seeds configured");

  for (idx, seed) in cfg.seed_li.iter().enumerate() {
    let bind_addr = local_bind_for_seed(cfg.peer_listen, *seed);
    let tag = (fnv_client_tag(&cfg.node_id, idx) & 0xFF) as u8;
    let route = DcidRoute::new(0, tag);
    let plain_cfg = PlainCfg::new(route)
      .with_mode(PlainMode::Crc32c)
      .with_max_streams_bidi(100_000);
    let ep = match PlainEndpoint::bind(net.clone(), bind_addr, plain_cfg) {
      Ok(ep) => ep,
      Err(err) => {
        last_err = format!("bind {bind_addr} failed: {err}");
        continue;
      }
    };
    let conn = match timeout(probe_dur, ep.connect(*seed)).await {
      Ok(Ok(conn)) => conn,
      Ok(Err(err)) => {
        last_err = format!("connect {seed} failed: {err}");
        continue;
      }
      Err(_) => {
        last_err = format!("connect {seed} timed out after {probe_dur:?}");
        continue;
      }
    };
    let client = SharedObj(Rc::new(PeerObjClient::remote(
      RpcClient::new(conn.clone()),
      rpc_timeout,
    )));
    match timeout(probe_dur, client.list_page(&ListPageReq::prefix(PROBE_PREFIX, 1))).await {
      Ok(Ok(_)) => {
        return Ok(ObjClientHandle {
          _ep: ep,
          _conn: conn,
          client,
          seed: *seed,
        });
      }
      Ok(Err(err)) => {
        last_err = format!("probe list_page on {seed} failed: {err}");
      }
      Err(_) => {
        last_err = format!("probe list_page on {seed} timed out after {probe_dur:?}");
      }
    }
  }

  Err(WorkerErr::ObjUnreachable(last_err.into_boxed_str()))
}

/// Discovers active compaction scopes from `compactions/<scope>/<ver>.acmp` keys.
pub async fn discover_scopes<O: ObjStore>(obj: &O) -> CompactResult<Vec<String>> {
  discover_scope_li(obj).await
}

/// Runs the async compaction worker loop on the active `hio` runtime until shutdown or reload.
///
/// Signals `on_ready` ONLY after `work_dir` creation and OS signal registration succeed.
pub async fn run_service_loop<O, F>(
  obj: O,
  cfg: &CompactCfg,
  on_ready: F,
) -> Result<RunExit, WorkerErr>
where
  O: ObjStore + Clone + 'static,
  F: FnOnce(),
{
  fs::create_dir_all(&cfg.work_dir).map_err(|source| WorkerErr::WorkDir {
    path: cfg.work_dir.display().to_string(),
    source,
  })?;

  let mut ctrl = open_control()?;
  let stop_fut = async move {
    let exit_kind = match ctrl.recv().await {
      Ok(ControlEvent::Reload) => RunExit::Reload,
      Ok(ControlEvent::Shutdown(_)) | Err(_) => RunExit::Shutdown,
    };
    let _ = ctrl.close();
    exit_kind
  };

  on_ready();
  info!(
    "anydb-compactd started node={} max_job_cnt={} poll_ms={} heartbeat_ms={} lease_timeout_ms={}",
    cfg.node_id, cfg.max_job_cnt, cfg.poll_ms, cfg.heartbeat_ms, cfg.lease_timeout_ms
  );

  let loop_cfg = LoopCfg {
    worker_id: Box::from(cfg.node_id.as_str()),
    poll_ms: cfg.poll_ms,
    heartbeat_ms: cfg.heartbeat_ms,
    lease_timeout_ms: cfg.lease_timeout_ms,
    shutdown_grace_ms: cfg.shutdown_grace_ms,
    max_job_cnt: cfg.max_job_cnt,
    bottommost_level: cfg.bottommost_level,
  };

  Ok(run_worker_loop(obj, &loop_cfg, stop_fut).await?)
}
