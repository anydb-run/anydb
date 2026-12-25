//! Asynchronous `hio` compaction worker loop, `ObjStore` RPC client, and drain lifecycle.

use core::{hash::BuildHasher, time::Duration};
use std::{
  io,
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
  process,
  rc::Rc,
};

use anydb_kv_compact_worker::{
  GcLoopCfg, LoopCfg, WorkerLoopEvent, discover_scope_li, run_worker_and_gc_loop,
};
use anydb_obj_server::PeerObjClient;
use anydb_spi_compact::{CompactErr, CompactResult};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::Epoch;
use hio::{
  PlatDriver, current_net_core,
  fs::create_dir_all,
  signal::{ControlEvent, open_control},
  time::timeout,
};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainConn, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use ihash::IBuildHasher;
use log::{info, warn};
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

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.0.delete_if_version(key, expected_version).await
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
  client: SharedObj<PeerObjClient<PlatDriver>>,
  seed: SocketAddr,
}

impl ObjClientHandle {
  /// Clones the lightweight `ObjStore` handle sharing the underlying QUIC RPC connection.
  pub fn store(&self) -> SharedObj<PeerObjClient<PlatDriver>> {
    self.client.clone()
  }

  /// Returns the cluster seed address that answered the startup readiness probe.
  pub const fn connected_seed(&self) -> SocketAddr {
    self.seed
  }
}

fn client_route_tag(node_id: &str, ep_idx: usize) -> u8 {
  let hash = IBuildHasher::default().hash_one((node_id, process::id(), ep_idx));
  // DcidRoute embeds an 8-bit client discriminator tag.
  (hash & 0xFF) as u8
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
  let mut ep_cache: Vec<(SocketAddr, PlainEndpoint<PlatDriver>)> = Vec::new();

  for seed in &cfg.seed_li {
    let bind_addr = local_bind_for_seed(cfg.peer_listen, *seed);
    let ep_pos = if let Some(pos) = ep_cache.iter().position(|(addr, _)| *addr == bind_addr) {
      pos
    } else {
      let tag = client_route_tag(&cfg.node_id, ep_cache.len());
      let plain_cfg = PlainCfg::new(DcidRoute::new(0, tag))
        .with_mode(PlainMode::Crc32c)
        .with_max_streams_bidi(100_000);
      let ep = match PlainEndpoint::bind(net.clone(), bind_addr, plain_cfg) {
        Ok(ep) => ep,
        Err(err) => {
          last_err = format!("bind {bind_addr} failed: {err}");
          continue;
        }
      };
      ep_cache.push((bind_addr, ep));
      ep_cache.len() - 1
    };
    let conn = match timeout(probe_dur, ep_cache[ep_pos].1.connect(*seed)).await {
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
    match timeout(
      probe_dur,
      client.list_page(&ListPageReq::prefix(PROBE_PREFIX, 1)),
    )
    .await
    {
      Ok(Ok(_)) => {
        let (_, ep) = ep_cache.swap_remove(ep_pos);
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
  create_dir_all(&cfg.work_dir)
    .await
    .map_err(|err| WorkerErr::WorkDir {
      path: cfg.work_dir.display().to_string(),
      source: io::Error::other(err),
    })?;

  let mut ctrl = open_control()?;
  let stop_fut = async move {
    let exit_kind = match ctrl.recv().await {
      Ok(ControlEvent::Reload) => RunExit::Reload,
      Ok(ControlEvent::Shutdown(_)) | Err(_) => RunExit::Shutdown,
    };
    if let Err(err) = ctrl.close() {
      warn!("failed to close compaction signal watcher: {err}");
    }
    exit_kind
  };

  on_ready();
  info!(
    "anydb-compactd started node={} max_job_cnt={} poll_ms={} heartbeat_ms={} lease_timeout_ms={} gc_grace_ms={}",
    cfg.node_id,
    cfg.max_job_cnt,
    cfg.poll_ms,
    cfg.heartbeat_ms,
    cfg.lease_timeout_ms,
    cfg.gc_grace_ms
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
  let gc_cfg = GcLoopCfg {
    grace_ms: cfg.gc_grace_ms,
    sweep_interval_ms: 0,
  };

  Ok(
    run_worker_and_gc_loop(obj, &loop_cfg, gc_cfg, stop_fut, |event| match event {
      WorkerLoopEvent::JobFailed { scope, job_id, err } => {
        warn!("compaction job failed scope={scope} job_id={job_id}: {err}");
      }
      WorkerLoopEvent::DiscoveryFailed { err } => {
        warn!("compaction scope discovery failed: {err}");
      }
      WorkerLoopEvent::ClaimFailed { scope, err } => {
        warn!("compaction job claim/reclaim failed scope={scope}: {err}");
      }
      WorkerLoopEvent::GcScopeFailed { scope, err } => {
        warn!("compaction safe-gc failed scope={scope}: {err}");
      }
      WorkerLoopEvent::GcBatchFailed { err } => {
        warn!("compaction safe-gc batch discovery failed: {err}");
      }
    })
    .await?,
  )
}
