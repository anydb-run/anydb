//! Asynchronous `hio` compaction worker loop, multi-seed failover `ObjStore` RPC client, and drain lifecycle.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  hash::BuildHasher,
  time::Duration,
};
use std::{
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_kv_compact_worker::{
  GcLoopCfg, LoopCfg, WorkerLoopEvent, discover_scope_li, run_worker_and_gc_loop,
};
use anydb_obj_server::PeerObjClient;
use anydb_spi_compact::{CompactErr, CompactResult};
use anydb_spi_obj::{
  DeleteCond, DirectTransferProbe, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjReadSession, ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq,
  StreamPutInit,
};
use anydb_spi_type::Epoch;
use hio::{
  PlatDriver, current_net_core,
  signal::{ControlEvent, open_control},
  sync::Mutex,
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
}

impl<O: ObjStreamStore> ObjStreamStore for SharedObj<O> {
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
  ) -> ObjResult<DirectTransferProbe> {
    self.0.probe_direct_transfer(key, range).await
  }
}

struct ActiveSeedConn {
  gen_id: u64,
  seed_idx: usize,
  seed: SocketAddr,
  _conn: PlainConn<PlatDriver>,
  rpc: RpcClient<PlatDriver>,
  client: Rc<PeerObjClient<PlatDriver>>,
}

type EndpointCache = Vec<(SocketAddr, Rc<PlainEndpoint<PlatDriver>>)>;

struct FailoverInner {
  node_id: Box<str>,
  peer_listen: SocketAddr,
  seed_li: Box<[SocketAddr]>,
  probe_dur: Duration,
  rpc_timeout: Duration,
  idem_salt: u64,
  next_idem: Cell<u64>,
  reconnect_lock: Mutex<()>,
  ep_cache: RefCell<EndpointCache>,
  active: RefCell<Option<ActiveSeedConn>>,
  last_seed_idx: Cell<usize>,
  next_gen: Cell<u64>,
}

/// Failover-capable `ObjStore` client that rotates across configured seeds on disconnect or RPC timeout.
pub struct FailoverObjClient {
  inner: FailoverInner,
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
}

impl ObjStreamStore for FailoverObjClient {
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    let (gen_id, seed_idx, rpc, client) = self.inner.active_or_reconnect().await?;
    match client.put_stream(init, next_chunk).await {
      Ok(meta) => Ok(meta),
      Err(err) => {
        if is_failover_err(&rpc, &err) {
          let _ = self.inner.failover_from(Some(gen_id), Some(seed_idx)).await;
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
    let (gen_id, seed_idx, rpc, client) = self.inner.active_or_reconnect().await?;
    match client.get_stream(req, on_chunk).await {
      Ok(bytes) => Ok(bytes),
      Err(err) => {
        if is_failover_err(&rpc, &err) {
          let _ = self.inner.failover_from(Some(gen_id), Some(seed_idx)).await;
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
}

fn splitmix64(mut x: u64) -> u64 {
  x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
  x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
  x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
  x ^ (x >> 31)
}

fn is_failover_err(rpc: &RpcClient<PlatDriver>, err: &ObjErr) -> bool {
  if rpc.is_closed() || rpc.is_peer_draining() {
    return true;
  }
  matches!(
    err,
    ObjErr::Backend(msg)
      if msg.starts_with("rpc timeout")
        || msg.starts_with("rpc peer draining")
        || msg.starts_with("rpc closed")
        || msg.starts_with("rpc transport error")
        || msg.starts_with("rpc overloaded")
  )
}

impl FailoverInner {
  fn new(cfg: &CompactCfg) -> Result<Self, WorkerErr> {
    if cfg.seed_li.is_empty() {
      return Err(WorkerErr::ObjUnreachable(Box::from("no seeds configured")));
    }
    let probe_dur = Duration::from_millis(cfg.lease_timeout_ms.clamp(1_000, 3_000));
    let rpc_timeout = Duration::from_millis(cfg.lease_timeout_ms.max(2_000));
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0_u64, |dur| {
        u64::try_from(dur.as_nanos()).unwrap_or_else(|_| dur.as_secs().wrapping_mul(1_000_000_007))
      });
    let salt_hash = IBuildHasher::default().hash_one((&cfg.node_id, process::id(), nanos));
    Ok(Self {
      node_id: Box::from(cfg.node_id.as_str()),
      peer_listen: cfg.peer_listen,
      seed_li: cfg.seed_li.clone().into_boxed_slice(),
      probe_dur,
      rpc_timeout,
      idem_salt: splitmix64(salt_hash).max(1),
      next_idem: Cell::new(0),
      reconnect_lock: Mutex::new(()),
      ep_cache: RefCell::new(Vec::new()),
      active: RefCell::new(None),
      last_seed_idx: Cell::new(0),
      next_gen: Cell::new(0),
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

  fn get_or_bind_ep(&self, bind_addr: SocketAddr) -> Result<Rc<PlainEndpoint<PlatDriver>>, String> {
    {
      let cache = self.ep_cache.borrow();
      if let Some((_, ep)) = cache.iter().find(|(addr, _)| *addr == bind_addr) {
        return Ok(Rc::clone(ep));
      }
    }
    let ep_idx = self.ep_cache.borrow().len();
    let tag = client_route_tag(&self.node_id, ep_idx);
    let plain_cfg = PlainCfg::new(DcidRoute::new(0, tag))
      .with_mode(PlainMode::Crc32c)
      .with_max_streams_bidi(100_000);
    let ep = PlainEndpoint::bind(current_net_core(), bind_addr, plain_cfg)
      .map_err(|err| format!("bind {bind_addr} failed: {err}"))?;
    let ep = Rc::new(ep);
    self.ep_cache.borrow_mut().push((bind_addr, Rc::clone(&ep)));
    Ok(ep)
  }

  async fn probe_seed(&self, seed_idx: usize) -> Result<ActiveSeedConn, String> {
    let seed = self.seed_li[seed_idx];
    let bind_addr = local_bind_for_seed(self.peer_listen, seed);
    let ep = self.get_or_bind_ep(bind_addr)?;
    let conn = match timeout(self.probe_dur, ep.connect(seed)).await {
      Ok(Ok(conn)) => conn,
      Ok(Err(err)) => return Err(format!("connect {seed} failed: {err}")),
      Err(_) => {
        return Err(format!(
          "connect {seed} timed out after {:?}",
          self.probe_dur
        ));
      }
    };
    let rpc = RpcClient::new(conn.clone());
    let client = Rc::new(PeerObjClient::remote(rpc.clone(), self.rpc_timeout));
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
          _conn: conn,
          rpc,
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
  ) -> Result<
    (
      u64,
      usize,
      RpcClient<PlatDriver>,
      Rc<PeerObjClient<PlatDriver>>,
    ),
    String,
  > {
    let len = self.seed_li.len();
    let mut last_err = String::from("no seeds configured");
    for offset in 0..len {
      let idx = (start_idx + offset) % len;
      match self.probe_seed(idx).await {
        Ok(conn) => {
          if let Some(prev) = prev_seed {
            if prev == conn.seed {
              info!("reconnected object store client to seed {}", conn.seed);
            } else {
              warn!("object store failed over from seed {prev} to {}", conn.seed);
            }
          }
          let out = (
            conn.gen_id,
            conn.seed_idx,
            conn.rpc.clone(),
            Rc::clone(&conn.client),
          );
          self.last_seed_idx.set(idx);
          *self.active.borrow_mut() = Some(conn);
          return Ok(out);
        }
        Err(err) => {
          last_err = err;
        }
      }
    }
    Err(last_err)
  }

  async fn active_or_reconnect(
    &self,
  ) -> ObjResult<(
    u64,
    usize,
    RpcClient<PlatDriver>,
    Rc<PeerObjClient<PlatDriver>>,
  )> {
    let dead_state = {
      let active = self.active.borrow();
      if let Some(conn) = active.as_ref() {
        if !conn.rpc.is_closed() && !conn.rpc.is_peer_draining() {
          return Ok((
            conn.gen_id,
            conn.seed_idx,
            conn.rpc.clone(),
            Rc::clone(&conn.client),
          ));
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
  ) -> ObjResult<(
    u64,
    usize,
    RpcClient<PlatDriver>,
    Rc<PeerObjClient<PlatDriver>>,
  )> {
    let _guard = self.reconnect_lock.lock().await;
    {
      let active = self.active.borrow();
      if let Some(conn) = active.as_ref()
        && !conn.rpc.is_closed()
        && !conn.rpc.is_peer_draining()
        && failed_gen.is_none_or(|g| conn.gen_id != g)
      {
        return Ok((
          conn.gen_id,
          conn.seed_idx,
          conn.rpc.clone(),
          Rc::clone(&conn.client),
        ));
      }
    }
    {
      let mut active = self.active.borrow_mut();
      if active.as_ref().is_some_and(|conn| {
        failed_gen.is_none_or(|g| conn.gen_id == g)
          || conn.rpc.is_closed()
          || conn.rpc.is_peer_draining()
      }) {
        *active = None;
      }
    }

    let len = self.seed_li.len();
    let prev_idx = failed_seed_idx.unwrap_or_else(|| self.last_seed_idx.get() % len);
    let prev_seed = self.seed_li[prev_idx];
    let start_idx = if len > 1 { (prev_idx + 1) % len } else { 0 };
    self
      .connect_rotation(start_idx, Some(prev_seed))
      .await
      .map_err(|err| {
        ObjErr::Backend(
          format!("object store failover failed across {len} seed(s): {err}").into_boxed_str(),
        )
      })
  }

  async fn run_op<'a, T, F, Fut>(&'a self, mut op: F) -> ObjResult<T>
  where
    F: FnMut(Rc<PeerObjClient<PlatDriver>>) -> Fut,
    Fut: Future<Output = ObjResult<T>> + 'a,
  {
    let max_attempts = self.seed_li.len().max(1) + 1;
    let mut next_target = self.active_or_reconnect().await?;
    for attempt in 0..max_attempts {
      let (gen_id, seed_idx, rpc, client) = next_target;
      match op(client).await {
        Ok(val) => return Ok(val),
        Err(err) if attempt + 1 < max_attempts && is_failover_err(&rpc, &err) => {
          warn!(
            "object store RPC failed on seed {} (attempt {}/{}): {err}",
            self.seed_li[seed_idx],
            attempt + 1,
            max_attempts
          );
          next_target = self.failover_from(Some(gen_id), Some(seed_idx)).await?;
        }
        Err(err) => return Err(err),
      }
    }
    Err(ObjErr::Backend(Box::from(
      "object store failover attempts exhausted",
    )))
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
  let inner = FailoverInner::new(cfg)?;
  if let Err(err) = inner.connect_rotation(0, None).await {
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
