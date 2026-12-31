//! Asynchronous `hio` compaction worker loop, multi-seed failover `ObjStore` RPC client, and drain lifecycle.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  hash::BuildHasher,
  time::Duration,
};
use std::{net::SocketAddr, rc::Rc};

use anydb_kv_compact_worker::{
  GcLoopCfg, LoopCfg, WorkerLoopEvent, discover_scope_li, run_worker_and_gc_loop,
};
use anydb_spi_compact::{CompactErr, CompactResult};
use anydb_spi_obj::{
  DeleteCond, DirectTransferProbe, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjReadSession, ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq,
  StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, NodeEndpointSet};
use hio_exec::{
  salt::{instance_salt, splitmix64},
  timeout,
};
use hio_rpc::{PathMeta, PathSlotView, PlaneMask};
use hio_signal::ControlEvent;
use hio_sync::Mutex;
use hio_trait::IoError;
use ihash::IBuildHasher;
use log::{info, warn};
use thiserror::Error;

use crate::{config::CompactCfg, rt::open_control};

mod bulk;
mod mtls;
mod refresh;

use bulk::{ReconnectBackoff, is_failover_err};
pub use bulk::{connect_bulk_endpoints, local_bind_for_seed, local_bind_for_seed_li};
use mtls::{
  CompactConn, CompactMp, CompactPeerClient, CompactTransportPool, build_peer_client,
  is_conn_alive, new_bulk_mp, resolve_peer_net_class, to_rpc_net_class,
};
pub use refresh::{
  EndpointFeed, TopoRefreshCfg, TopoRefreshHandle, merge_bulk_endpoints,
  run_service_loop_with_refresh, spawn_topo_refresh_task,
};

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
  /// No configured cluster seed accepted QUIC RPC connection or answered `ObjStore` probe.
  #[error("object store unreachable across all configured seeds: {0}")]
  ObjUnreachable(Box<str>),
  /// Failed to arm OS signal watchers or runtime hooks.
  #[error("signal watcher initialization failed: {0}")]
  Signal(#[from] IoError),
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

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.0.delete(key, cond).await
  }

  async fn open_read_session(&self, key: &ObjKey) -> ObjResult<ObjReadSession> {
    self.0.open_read_session(key).await
  }

  async fn range_read_with_session(
    &self,
    session: &ObjReadSession,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    self.0.range_read_with_session(session, range).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.0.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.0.fence_epoch(scope, epoch).await
  }

  fn max_stream_obj_bytes(&self) -> Option<u64> {
    self.0.max_stream_obj_bytes()
  }
}

impl<O: ObjStreamStore> ObjStreamStore for SharedObj<O> {
  type PinnedFile = O::PinnedFile;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.0.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.0.get_stream(req, on_chunk).await
  }

  async fn probe_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferProbe<Self::PinnedFile>> {
    self.0.probe_direct_transfer(key, range).await
  }
}

/// Connected seed generation spanning one or more `BULK` paths.
#[derive(Clone)]
struct ActiveSeedConn {
  gen_id: u64,
  seed_idx: usize,
  seed: SocketAddr,
  rpc: Rc<CompactMp>,
  conns: Rc<Vec<(SocketAddr, CompactConn)>>,
  client: Rc<CompactPeerClient>,
}

impl ActiveSeedConn {
  /// Returns `true` when at least one registered path connection is open and not draining.
  fn is_alive(&self) -> bool {
    self.conns.iter().any(|(_, conn)| is_conn_alive(conn))
  }
}

struct FailoverInner {
  peer_listen: SocketAddr,
  peer_listen_li: Box<[SocketAddr]>,
  seed_li: Box<[SocketAddr]>,
  obj_peer_li: Box<[SocketAddr]>,
  advertise_endpoints: Option<NodeEndpointSet>,
  endpoints: RefCell<Option<NodeEndpointSet>>,
  probe_dur: Duration,
  rpc_timeout: Duration,
  idem_salt: u64,
  next_idem: Cell<u64>,
  reconnect_lock: Mutex<()>,
  transport: CompactTransportPool,
  active: RefCell<Option<ActiveSeedConn>>,
  last_seed_idx: Cell<usize>,
  next_gen: Cell<u64>,
  reconnect_backoff: ReconnectBackoff,
}

/// Failover-capable `ObjStore` client that rotates across configured seeds on disconnect or RPC timeout.
pub struct FailoverObjClient {
  inner: Rc<FailoverInner>,
}

impl FailoverObjClient {
  /// Hot-updates active `BULK` multi-path slots to match `endpoints`, preserving healthy paths.
  pub async fn update_endpoints(&self, endpoints: &NodeEndpointSet) -> Result<(), WorkerErr> {
    self.inner.update_endpoints(endpoints).await
  }
}

impl ObjStore for FailoverObjClient {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let idem_key = self.inner.alloc_idem_key();
    self
      .inner
      .run_op(|client| {
        let cond = cond.clone();
        async move { client.put_with_idem(key, data, cond, idem_key).await }
      })
      .await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self
      .inner
      .run_op(|client| async move { client.get(key).await })
      .await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self
      .inner
      .run_op(|client| async move { client.range_read(key, range).await })
      .await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self
      .inner
      .run_op(|client| async move { client.head(key).await })
      .await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self
      .inner
      .run_op(|client| {
        let cond = cond.clone();
        async move { client.delete(key, cond).await }
      })
      .await
  }

  async fn open_read_session(&self, key: &ObjKey) -> ObjResult<ObjReadSession> {
    self
      .inner
      .run_op(|client| async move { client.open_read_session(key).await })
      .await
  }

  async fn range_read_with_session(
    &self,
    session: &ObjReadSession,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    self
      .inner
      .run_op(|client| async move { client.range_read_with_session(session, range).await })
      .await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self
      .inner
      .run_op(|client| async move { client.list_page(req).await })
      .await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self
      .inner
      .run_op(|client| async move { client.fence_epoch(scope, epoch).await })
      .await
  }

  fn max_stream_obj_bytes(&self) -> Option<u64> {
    self
      .inner
      .active
      .borrow()
      .as_ref()
      .and_then(|conn| conn.client.max_stream_obj_bytes())
  }
}

impl ObjStreamStore for FailoverObjClient {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let active = self.inner.active_or_reconnect().await?;
    match active.client.put_stream(init, next_chunk).await {
      Ok(meta) => Ok(meta),
      Err(err) => {
        if is_failover_err(&active.rpc, &active.conns, &err) {
          let _ = self
            .inner
            .failover_from(Some(active.gen_id), Some(active.seed_idx))
            .await;
        }
        Err(err)
      }
    }
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    let active = self.inner.active_or_reconnect().await?;
    match active.client.get_stream(req, on_chunk).await {
      Ok(bytes) => Ok(bytes),
      Err(err) => {
        if is_failover_err(&active.rpc, &active.conns, &err) {
          let _ = self
            .inner
            .failover_from(Some(active.gen_id), Some(active.seed_idx))
            .await;
        }
        Err(err)
      }
    }
  }

  async fn probe_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferProbe> {
    self
      .inner
      .run_op(|client| async move { client.probe_direct_transfer(key, range).await })
      .await
  }
}

/// Connected QUIC object-storage handle backed by a multi-seed failover client.
pub struct ObjClientHandle {
  client: SharedObj<FailoverObjClient>,
}

impl ObjClientHandle {
  /// Clones the lightweight `ObjStore` handle sharing the failover-capable QUIC RPC pool.
  pub fn store(&self) -> SharedObj<FailoverObjClient> {
    self.client.clone()
  }

  /// Returns the currently active cluster seed address (or the most recently connected seed).
  pub fn connected_seed(&self) -> SocketAddr {
    self.client.0.inner.connected_seed()
  }

  /// Returns live views of the active multi-path `BULK` slots.
  pub fn bulk_slot_views(&self) -> Vec<PathSlotView> {
    self.client.0.inner.bulk_slot_views()
  }

  /// Returns the number of active multi-path `BULK` slots.
  pub fn bulk_path_count(&self) -> usize {
    self.client.0.inner.bulk_path_count()
  }

  /// Hot-updates active `BULK` multi-path slots to match `endpoints`, preserving healthy paths.
  pub async fn update_endpoints(&self, endpoints: &NodeEndpointSet) -> Result<(), WorkerErr> {
    self.client.0.update_endpoints(endpoints).await
  }

  /// Returns a cloned snapshot of the currently tracked endpoint set, if any.
  pub(crate) fn current_endpoints(&self) -> Option<NodeEndpointSet> {
    self.client.0.inner.endpoints.borrow().clone()
  }

  /// Returns `true` when client-side peer mTLS credentials are loaded.
  pub(crate) fn has_client_mtls(&self) -> bool {
    self.client.0.inner.transport.has_client_mtls()
  }
}

impl FailoverInner {
  fn new(cfg: &CompactCfg) -> Result<Self, WorkerErr> {
    if cfg.seed_li.is_empty() && cfg.obj_peer_li.is_empty() {
      return Err(WorkerErr::ObjUnreachable(Box::from("no seeds configured")));
    }
    let transport = CompactTransportPool::new(cfg)?;
    let probe_dur = Duration::from_millis(cfg.lease_timeout_ms.clamp(1_000, 3_000));
    let rpc_timeout = Duration::from_millis(cfg.lease_timeout_ms.max(2_000));
    let node_hash = IBuildHasher::default().hash_one(&cfg.node_id);
    let peer_listen_li: Box<[SocketAddr]> = if cfg.peer_listen_li.is_empty() {
      Box::new([cfg.peer_listen])
    } else {
      cfg.peer_listen_li.clone().into_boxed_slice()
    };
    let seed_li: Box<[SocketAddr]> = if cfg.obj_peer_li.is_empty() {
      cfg.seed_li.clone().into_boxed_slice()
    } else {
      cfg.obj_peer_li.clone().into_boxed_slice()
    };
    Ok(Self {
      peer_listen: cfg.peer_listen,
      peer_listen_li,
      seed_li,
      obj_peer_li: cfg.obj_peer_li.clone().into_boxed_slice(),
      advertise_endpoints: cfg.advertise_endpoint_li.clone(),
      endpoints: RefCell::new(None),
      probe_dur,
      rpc_timeout,
      idem_salt: instance_salt(node_hash),
      next_idem: Cell::new(0),
      reconnect_lock: Mutex::new(()),
      transport,
      active: RefCell::new(None),
      last_seed_idx: Cell::new(0),
      next_gen: Cell::new(0),
      reconnect_backoff: ReconnectBackoff::new(),
    })
  }

  fn alloc_idem_key(&self) -> u64 {
    let seq = self.next_idem.get();
    self.next_idem.set(seq.wrapping_add(1));
    splitmix64(self.idem_salt ^ seq).max(1)
  }

  fn connected_seed(&self) -> SocketAddr {
    if let Some(conn) = self.active.borrow().as_ref() {
      return conn.seed;
    }
    self.seed_li[self.last_seed_idx.get() % self.seed_li.len()]
  }

  async fn probe_seed(&self, seed_idx: usize) -> Result<ActiveSeedConn, String> {
    let seed = self.seed_li[seed_idx];
    let bind_addr = local_bind_for_seed_li(&self.peer_listen_li, self.peer_listen, seed);
    let net_class = to_rpc_net_class(resolve_peer_net_class(
      seed,
      self.advertise_endpoints.as_ref(),
      1,
    ));
    let conn = self
      .transport
      .dial(bind_addr, seed, net_class, self.probe_dur)
      .await?;
    let rpc = Rc::new(new_bulk_mp());
    rpc
      .add_path(
        PathMeta::new(seed)
          .with_net_class(net_class)
          .with_planes(PlaneMask::BULK),
        conn.clone(),
      )
      .map_err(|err| format!("register bulk path {seed} failed: {err}"))?;
    let conns = Rc::new(vec![(seed, conn)]);
    let client = Rc::new(
      build_peer_client(Rc::clone(&rpc), Vec::clone(&conns), self.rpc_timeout)
        .map_err(|err| format!("build bulk multipath client for {seed} failed: {err}"))?,
    );
    match timeout(
      self.probe_dur,
      client.list_page(&ListPageReq::prefix(PROBE_PREFIX, 1)),
    )
    .await
    {
      Ok(Ok(_)) => {
        let gen_id = self.next_gen.get().wrapping_add(1).max(1);
        self.next_gen.set(gen_id);
        Ok(ActiveSeedConn {
          gen_id,
          seed_idx,
          seed,
          rpc,
          conns,
          client,
        })
      }
      Ok(Err(err)) => Err(format!("probe list_page on {seed} failed: {err}")),
      Err(_) => Err(format!(
        "probe list_page on {seed} timed out after {:?}",
        self.probe_dur
      )),
    }
  }

  async fn connect_rotation(
    &self,
    start_idx: usize,
    prev_seed: Option<SocketAddr>,
    attempted: &mut Vec<SocketAddr>,
    prior_err: Option<String>,
  ) -> Result<ActiveSeedConn, String> {
    let len = self.seed_li.len();
    let mut last_err = prior_err.unwrap_or_else(|| String::from("no seeds configured"));
    for offset in 0..len {
      let idx = (start_idx + offset) % len;
      let seed = self.seed_li[idx];
      if attempted.contains(&seed) {
        continue;
      }
      attempted.push(seed);
      match self.probe_seed(idx).await {
        Ok(conn) => {
          if let Some(prev) = prev_seed {
            if prev == conn.seed {
              info!("reconnected object store client to seed {}", conn.seed);
            } else {
              warn!("object store failed over from seed {prev} to {}", conn.seed);
            }
          }
          self.last_seed_idx.set(idx);
          *self.active.borrow_mut() = Some(conn.clone());
          return Ok(conn);
        }
        Err(err) => {
          last_err = err;
        }
      }
    }
    Err(last_err)
  }

  async fn active_or_reconnect(&self) -> ObjResult<ActiveSeedConn> {
    let dead_state = {
      let active = self.active.borrow();
      if let Some(conn) = active.as_ref() {
        if conn.is_alive() {
          return Ok(conn.clone());
        }
        (Some(conn.gen_id), Some(conn.seed_idx))
      } else {
        (None, None)
      }
    };
    self.failover_from(dead_state.0, dead_state.1).await
  }

  async fn failover_from(
    &self,
    failed_gen: Option<u64>,
    failed_seed_idx: Option<usize>,
  ) -> ObjResult<ActiveSeedConn> {
    let _guard = self.reconnect_lock.lock().await;
    {
      let active = self.active.borrow();
      if let Some(conn) = active.as_ref()
        && conn.is_alive()
        && failed_gen.is_none_or(|g| conn.gen_id != g)
      {
        return Ok(conn.clone());
      }
    }
    {
      let mut active = self.active.borrow_mut();
      if active
        .as_ref()
        .is_some_and(|conn| failed_gen.is_none_or(|g| conn.gen_id == g) || !conn.is_alive())
      {
        *active = None;
      }
    }

    let len = self.seed_li.len();
    let prev_idx = failed_seed_idx.unwrap_or_else(|| self.last_seed_idx.get() % len);
    let prev_seed = self.seed_li[prev_idx];
    let start_idx = if len > 1 { (prev_idx + 1) % len } else { 0 };
    self.reconnect_backoff.wait().await;
    // Track dialed addresses across all candidate sources so each SocketAddr is dialed <= 1 time.
    let mut attempted: Vec<SocketAddr> = Vec::new();
    let mut prior_err: Option<String> = None;
    let ep_set_opt = { self.endpoints.borrow().clone() };
    if let Some(ep_set) = ep_set_opt {
      match self.probe_bulk_endpoints(&ep_set, &mut attempted).await {
        Ok(conn) => {
          *self.active.borrow_mut() = Some(conn.clone());
          self.reconnect_backoff.record_ok();
          return Ok(conn);
        }
        Err(err) => {
          prior_err = Some(err);
        }
      }
    }
    if !self.obj_peer_li.is_empty() {
      let before_attempted = attempted.len();
      match self.probe_obj_peer_li(&mut attempted).await {
        Ok(conn) => {
          *self.active.borrow_mut() = Some(conn.clone());
          self.reconnect_backoff.record_ok();
          return Ok(conn);
        }
        Err(err) => {
          if attempted.len() > before_attempted || prior_err.is_none() {
            prior_err = Some(err);
          }
        }
      }
    }
    match self
      .connect_rotation(start_idx, Some(prev_seed), &mut attempted, prior_err)
      .await
    {
      Ok(conn) => {
        self.reconnect_backoff.record_ok();
        Ok(conn)
      }
      Err(err) => {
        self.reconnect_backoff.record_fail();
        Err(ObjErr::Backend(
          format!("object store failover failed across {len} seed(s): {err}").into_boxed_str(),
        ))
      }
    }
  }

  async fn run_op<'a, T, F, Fut>(&'a self, mut op: F) -> ObjResult<T>
  where
    F: FnMut(Rc<CompactPeerClient>) -> Fut,
    Fut: Future<Output = ObjResult<T>> + 'a,
  {
    let max_attempts = self.seed_li.len().max(1) + 1;
    let mut next_target = self.active_or_reconnect().await?;
    for attempt in 0..max_attempts {
      match op(Rc::clone(&next_target.client)).await {
        Ok(val) => return Ok(val),
        Err(err)
          if attempt + 1 < max_attempts
            && is_failover_err(&next_target.rpc, &next_target.conns, &err) =>
        {
          warn!(
            "object store RPC failed on seed {} (attempt {}/{}): {err}",
            next_target.seed,
            attempt + 1,
            max_attempts
          );
          next_target = self
            .failover_from(Some(next_target.gen_id), Some(next_target.seed_idx))
            .await?;
        }
        Err(err) => return Err(err),
      }
    }
    Err(ObjErr::Backend(Box::from(
      "object store failover attempts exhausted",
    )))
  }
}

/// Connects to the first reachable `ObjRpcServer` in `cfg.obj_peer_li` / `cfg.seed_li` and verifies readiness.
pub async fn connect_and_probe_obj(cfg: &CompactCfg) -> Result<ObjClientHandle, WorkerErr> {
  let inner = Rc::new(FailoverInner::new(cfg)?);
  let mut attempted: Vec<SocketAddr> = Vec::new();
  if !inner.obj_peer_li.is_empty() {
    match inner.probe_obj_peer_li(&mut attempted).await {
      Ok(conn) => {
        *inner.active.borrow_mut() = Some(conn);
        return Ok(ObjClientHandle {
          client: SharedObj(Rc::new(FailoverObjClient { inner })),
        });
      }
      Err(peer_err) => {
        if let Err(seed_err) = inner
          .connect_rotation(0, None, &mut attempted, Some(peer_err.clone()))
          .await
        {
          return Err(WorkerErr::ObjUnreachable(
            format!("{peer_err}; obj_peer_li rotation failed: {seed_err}").into_boxed_str(),
          ));
        }
        return Ok(ObjClientHandle {
          client: SharedObj(Rc::new(FailoverObjClient { inner })),
        });
      }
    }
  }
  if let Err(err) = inner.connect_rotation(0, None, &mut attempted, None).await {
    return Err(WorkerErr::ObjUnreachable(err.into_boxed_str()));
  }
  Ok(ObjClientHandle {
    client: SharedObj(Rc::new(FailoverObjClient { inner })),
  })
}

/// Discovers active compaction scopes from `compactions/<scope>/<ver>.acmp` keys.
pub async fn discover_scopes<O: ObjStore>(obj: &O) -> CompactResult<Vec<String>> {
  discover_scope_li(obj).await
}

/// Runs the async compaction worker loop on the active `hio` runtime until shutdown or reload.
///
/// Signals `on_ready` ONLY after OS signal registration succeeds.
pub async fn run_service_loop<O, F>(
  obj: O,
  cfg: &CompactCfg,
  on_ready: F,
) -> Result<RunExit, WorkerErr>
where
  O: ObjStore + ObjStreamStore + Clone + 'static,
  F: FnOnce(),
{
  let mut ctrl = open_control()?;
  let stop_fut = async move {
    let exit_kind = match ctrl.recv().await {
      Ok(ControlEvent::Reload) => RunExit::Reload,
      Ok(ControlEvent::Shutdown(_)) => RunExit::Shutdown,
      Err(err) => {
        warn!("compaction signal watcher recv failed, triggering shutdown: {err}");
        RunExit::Shutdown
      }
    };
    if let Err(err) = ctrl.close() {
      warn!("failed to close compaction signal watcher: {err}");
    }
    exit_kind
  };

  on_ready();
  info!(
    "anydb-compactd started node={} max_job_cnt={} poll_ms={} heartbeat_ms={} lease_timeout_ms={} gc_grace_ms={} peer_listen_cnt={} advertise_endpoint_cnt={}",
    cfg.node_id,
    cfg.max_job_cnt,
    cfg.poll_ms,
    cfg.heartbeat_ms,
    cfg.lease_timeout_ms,
    cfg.gc_grace_ms,
    cfg.peer_listen_li.len(),
    cfg
      .advertise_endpoint_li
      .as_ref()
      .map_or(0, NodeEndpointSet::len)
  );

  let loop_cfg = LoopCfg {
    worker_id: Box::from(cfg.node_id.as_str()),
    poll_ms: cfg.poll_ms,
    heartbeat_ms: cfg.heartbeat_ms,
    lease_timeout_ms: cfg.lease_timeout_ms,
    shutdown_grace_ms: cfg.shutdown_grace_ms,
    max_job_cnt: cfg.max_job_cnt,
    bottommost_level: cfg.bottommost_level,
    staging_dir: Some(cfg.work_dir.clone()),
  };
  let gc_cfg = GcLoopCfg {
    grace_ms: cfg.gc_grace_ms,
    sweep_interval_ms: 0,
    max_entries: 65_536,
    scope_quota: 4_096,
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
