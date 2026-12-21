//! Node-level two-level region route mesh over lock-free SPSC rings.
//!
//! Every SQL worker core keeps a compact L1 [`LocalRegionCache`] for hot hits.
//! A miss or stale split is routed by the queried key to one hash shard whose
//! L2 table on the owning core coalesces duplicate cold lookups through a
//! shard-local [`SingleFlight`] before the Infra core issues one PD
//! `QueryRegion` per batch. Updates and invalidations are broadcast over the
//! same ordered rings so stale routes cannot survive a split.

use core::{cell::Cell, future::Future};
use std::{
  cell::RefCell,
  collections::{BTreeMap, VecDeque},
  hash::Hasher,
  rc::Rc,
  time::Instant,
};

use anydb_base::{FlowError, SingleFlight, TimeoutBudget, precheck, with_budget};
use anydb_kv_proto::pdpb;
use hio::{
  Either,
  chan::{
    AsyncTx, Mux,
    oneshot::{self, OneshotTx},
    spsc,
  },
  select,
  sync::{AbortSource, AbortToken, Mutex},
  try_spawn_local,
};
use ihash::IHasher;

use crate::{
  error::{KvError, KvResult},
  pd::PdClient,
};

mod cache;
pub use cache::{L2Entry, L2RouteCache};

/// Compact per-core L1 hot table kept on every SQL worker core.
pub const MESH_L1_REGION_CAPACITY: usize = 2_048;
/// Per-shard L2 table capacity; total node L2 is `worker_cnt * this`.
pub const MESH_L2_SHARD_CAPACITY: usize = 1_024;
/// Depth of each directed SPSC ring between cores.
const REGION_MESH_RING_CAP: usize = 256;

/// Installer moving one worker core's route shard endpoint onto its thread.
pub type RegionMeshInstaller = Box<dyn FnOnce() + Send>;

/// One worker query forwarded to its owning shard.
struct RegionQueryMsg {
  req: pdpb::QueryRegionRequest,
  budget: TimeoutBudget,
  reply: OneshotTx<KvResult<pdpb::QueryRegionResponse>>,
}

/// One L2 miss forwarded to the Infra core's PD proxy.
struct RouteFetchMsg {
  req: pdpb::QueryRegionRequest,
  budget: TimeoutBudget,
  reply: OneshotTx<KvResult<pdpb::QueryRegionResponse>>,
}

/// Message travelling over one directed core-to-shard SPSC ring.
enum MeshMsg {
  Query(Box<RegionQueryMsg>),
  InvalidateRegion { id: u64 },
  InvalidateRange { start: Vec<u8>, end: Vec<u8> },
}

type ShardTx = AsyncTx<spsc::Ring<MeshMsg>>;
type ShardTxSlot = Option<Mutex<ShardTx>>;
type InfraTx = Rc<Mutex<AsyncTx<spsc::Ring<RouteFetchMsg>>>>;
type RegionMeshMount = (Rc<RegionRouteMesh>, AbortSource);
type RegionMeshStarter = Box<dyn FnOnce(Rc<PdClient>, AbortToken) + Send>;
type RegionMeshEndpoints = (RegionMeshStarter, Vec<RegionMeshInstaller>);

/// Hash shard assignment of one query request.
fn shard_of(worker_cnt: usize, req: &pdpb::QueryRegionRequest) -> usize {
  if worker_cnt <= 1 {
    return 0;
  }
  let mut hasher = IHasher::new();
  if let Some(key) = req.key_li.first().or_else(|| req.prev_key_li.first()) {
    hasher.write(key);
  } else if let Some(id) = req.id_li.first() {
    hasher.write_u64(*id);
  }
  usize::try_from(hasher.finish() % (worker_cnt as u64)).unwrap_or(0)
}

/// Single-flight dedup key of one query request.
fn flight_key(req: &pdpb::QueryRegionRequest) -> Vec<u8> {
  if let Some(key) = req.key_li.first().or_else(|| req.prev_key_li.first()) {
    return key.clone();
  }
  if let Some(id) = req.id_li.first() {
    return id.to_be_bytes().to_vec();
  }
  Vec::new()
}

type RecentRespMap = Rc<RefCell<BTreeMap<Vec<u8>, pdpb::QueryRegionResponse>>>;

struct LocalShard {
  cache: Rc<RefCell<L2RouteCache>>,
  recent: RecentRespMap,
  flight: Rc<SingleFlight<Vec<u8>>>,
  infra_tx: InfraTx,
  abort: AbortToken,
}

struct ControlQueue {
  tx_li: Rc<Vec<ShardTxSlot>>,
  pending: RefCell<VecDeque<(usize, MeshMsg)>>,
  draining: Cell<bool>,
}

fn try_send_control(tx_li: &[ShardTxSlot], owner: usize, msg: MeshMsg) -> Result<(), MeshMsg> {
  let Some(slot) = tx_li.get(owner).and_then(Option::as_ref) else {
    return Err(msg);
  };
  let Ok(tx) = slot.try_lock() else {
    return Err(msg);
  };
  tx.try_send(msg).map_err(|err| err.into_inner())
}

impl ControlQueue {
  fn new(tx_li: Rc<Vec<ShardTxSlot>>) -> Self {
    Self {
      tx_li,
      pending: RefCell::new(VecDeque::new()),
      draining: Cell::new(false),
    }
  }

  fn enqueue(self: &Rc<Self>, owner: usize, msg: MeshMsg) {
    let msg = match try_send_control(&self.tx_li, owner, msg) {
      Ok(()) => return,
      Err(msg) => msg,
    };
    self.pending.borrow_mut().push_back((owner, msg));
    if self.draining.get() {
      return;
    }
    self.draining.set(true);
    let queue = Rc::clone(self);
    let task = async move {
      let _ = queue.drain_claimed().await;
    };
    match try_spawn_local(task) {
      Ok(handle) => handle.detach(),
      Err(_) => self.draining.set(false),
    }
  }

  async fn drain_claimed(&self) -> KvResult<()> {
    loop {
      let next = self.pending.borrow_mut().pop_front();
      let Some((owner, msg)) = next else {
        self.draining.set(false);
        return Ok(());
      };
      let Some(slot) = self.tx_li.get(owner).and_then(Option::as_ref) else {
        continue;
      };
      let mut tx = slot.lock().await;
      if tx.send(msg).await.is_err() {
        self.draining.set(false);
        return Err(KvError::RegionError("region mesh shard closed"));
      }
    }
  }
}

/// Worker-core endpoint of the two-level region route mesh.
#[doc(hidden)]
pub struct RegionRouteMesh {
  worker_cnt: usize,
  self_idx: usize,
  tx_li: Rc<Vec<ShardTxSlot>>,
  control: Rc<ControlQueue>,
  local: Rc<LocalShard>,
}

impl RegionRouteMesh {
  async fn send_shard(&self, owner: usize, msg: MeshMsg) -> KvResult<()> {
    let Some(slot) = self.tx_li.get(owner).and_then(Option::as_ref) else {
      return Err(KvError::RegionError("region mesh shard sender missing"));
    };
    let mut tx = slot.lock().await;
    tx
      .send(msg)
      .await
      .map_err(|_| KvError::RegionError("region mesh shard closed"))
  }

  async fn flush_controls(&self) -> KvResult<()> {
    loop {
      while self.control.draining.get() {
        hio::yield_now().await;
      }
      if self.control.pending.borrow().is_empty() {
        return Ok(());
      }
      self.control.draining.set(true);
      self.control.drain_claimed().await?;
    }
  }

  pub(crate) fn broadcast_region(&self, id: u64) {
    self.local.cache.borrow_mut().invalidate_region(id);
    self.local.recent.borrow_mut().clear();
    for owner in 0..self.worker_cnt {
      if owner != self.self_idx {
        self
          .control
          .enqueue(owner, MeshMsg::InvalidateRegion { id });
      }
    }
  }

  pub(crate) fn broadcast_range(&self, start: &[u8], end: &[u8]) {
    self
      .local
      .cache
      .borrow_mut()
      .invalidate_range(start, end);
    self.local.recent.borrow_mut().clear();
    for owner in 0..self.worker_cnt {
      if owner != self.self_idx {
        self.control.enqueue(
          owner,
          MeshMsg::InvalidateRange {
            start: start.to_vec(),
            end: end.to_vec(),
          },
        );
      }
    }
  }

  /// Node-level QueryRegion proxy: L1 miss routes to one hash shard and only a
  /// shard miss reaches the Infra core's single PD `QueryRegion` stream.
  #[doc(hidden)]
  pub async fn query_region_with(
    &self,
    req: pdpb::QueryRegionRequest,
    budget: TimeoutBudget,
  ) -> KvResult<pdpb::QueryRegionResponse> {
    self.flush_controls().await?;
    let owner = shard_of(self.worker_cnt, &req);
    if owner == self.self_idx {
      let (reply, reply_rx) = oneshot::channel();
      let reply_slot = Rc::new(RefCell::new(Some(reply)));
      let task_slot = Rc::clone(&reply_slot);
      let task_cache = Rc::clone(&self.local.cache);
      let task_recent = Rc::clone(&self.local.recent);
      let task_flight = Rc::clone(&self.local.flight);
      let task_infra = Rc::clone(&self.local.infra_tx);
      let task_abort = self.local.abort.clone();
      let task = async move {
        let Some(reply) = task_slot.borrow_mut().take() else {
          return;
        };
        serve_query(
          task_cache,
          task_recent,
          task_flight,
          task_infra,
          RegionQueryMsg {
            req,
            budget,
            reply,
          },
          task_abort,
        )
        .await;
      };
      match try_spawn_local(task) {
        Ok(handle) => handle.detach(),
        Err(_) => {
          if let Some(reply) = reply_slot.borrow_mut().take() {
            let _ = reply.send(Err(KvError::RegionError(
              "region mesh local query spawn failed",
            )));
          }
        }
      }
      return match reply_rx.await {
        Ok(result) => result,
        Err(_) => Err(KvError::RegionError("region mesh query reply closed")),
      };
    }
    let (reply, mut reply_rx) = oneshot::channel();
    let msg = MeshMsg::Query(Box::new(RegionQueryMsg {
      req,
      budget,
      reply,
    }));
    match with_budget(self.send_shard(owner, msg), budget, Instant::now(), None).await {
      Ok(result) => result?,
      Err(flow) => return Err(map_flow(flow)),
    }
    match with_budget(&mut reply_rx, budget, Instant::now(), None).await {
      Ok(Ok(result)) => result,
      Ok(Err(_)) => Err(KvError::RegionError("region mesh query reply closed")),
      Err(flow) => Err(map_flow(flow)),
    }
  }
}

fn map_flow(err: FlowError) -> KvError {
  match err {
    FlowError::Timeout(kind) => KvError::Timeout(kind),
    other => KvError::Flow(other),
  }
}

thread_local! {
  /// Node route mesh handle installed on the current SQL worker core.
  static CURRENT_REGION_MESH: RefCell<Option<RegionMeshMount>> = const { RefCell::new(None) };
}

/// Returns the installed route mesh handle of the current worker core.
pub(crate) fn current_region_mesh() -> Option<Rc<RegionRouteMesh>> {
  CURRENT_REGION_MESH.with(|slot| slot.borrow().as_ref().map(|(mesh, _)| Rc::clone(mesh)))
}

/// Stops the current core's route shard and clears its mesh handle.
pub(crate) fn clear_region_mesh() {
  let removed = CURRENT_REGION_MESH.with(|slot| slot.borrow_mut().take());
  if let Some((_, abort)) = removed {
    abort.abort();
  }
}

fn install_region_mesh(handle: Rc<RegionRouteMesh>, abort: AbortSource) {
  clear_region_mesh();
  CURRENT_REGION_MESH.with(|slot| {
    *slot.borrow_mut() = Some((handle, abort));
  });
}

/// Node-level source executing one single-flight `QueryRegion` miss.
#[doc(hidden)]
pub trait RouteQuerySource: Clone + 'static {
  /// Issues one bounded PD `QueryRegion` request.
  fn query_region_with(
    &self,
    req: pdpb::QueryRegionRequest,
    budget: TimeoutBudget,
  ) -> impl Future<Output = KvResult<pdpb::QueryRegionResponse>>;
}

impl RouteQuerySource for Rc<PdClient> {
  fn query_region_with(
    &self,
    req: pdpb::QueryRegionRequest,
    budget: TimeoutBudget,
  ) -> impl Future<Output = KvResult<pdpb::QueryRegionResponse>> {
    let pd = Rc::clone(self);
    async move { PdClient::query_region_with(&pd, req, budget).await }
  }
}

/// Infra-core service receiving L2 misses and forwarding them to PD.
#[doc(hidden)]
pub struct RegionMeshService {
  mux: Mux<spsc::Ring<RouteFetchMsg>>,
}

impl RegionMeshService {
  /// Issues one PD `QueryRegion` per shard miss until aborted.
  #[doc(hidden)]
  pub async fn run<S: RouteQuerySource>(mut self, source: S, abort: AbortToken) {
    loop {
      match select(self.mux.recv_async(), abort.aborted()).await {
        Either::Left(Ok(msg)) => {
          let RouteFetchMsg { req, budget, reply } = msg;
          if reply.is_closed() {
            continue;
          }
          let reply_slot = Rc::new(RefCell::new(Some(reply)));
          let task_slot = Rc::clone(&reply_slot);
          let task_source = source.clone();
          let task_abort = abort.clone();
          let task = async move {
            let Some(reply) = task_slot.borrow_mut().take() else {
              return;
            };
            if reply.is_closed() || task_abort.is_aborted() {
              let _ = reply.send(Err(KvError::Flow(FlowError::Canceled)));
              return;
            }
            let result = task_source.query_region_with(req, budget).await;
            let _ = reply.send(result);
          };
          match try_spawn_local(task) {
            Ok(handle) => handle.detach(),
            Err(_) => {
              if let Some(reply) = reply_slot.borrow_mut().take() {
                let _ = reply.send(Err(KvError::RegionError(
                  "region mesh query spawn failed",
                )));
              }
            }
          }
        }
        Either::Left(Err(_)) | Either::Right(()) => break,
      }
    }
  }
}

/// Serves one shard core's L2 lookups, updates and single-flight fetches.
async fn serve_shard(
  mut mux: Mux<spsc::Ring<MeshMsg>>,
  cache: Rc<RefCell<L2RouteCache>>,
  recent: RecentRespMap,
  flight: Rc<SingleFlight<Vec<u8>>>,
  infra_tx: Rc<Mutex<AsyncTx<spsc::Ring<RouteFetchMsg>>>>,
  abort: AbortToken,
) {
  loop {
    let msg = match select(mux.recv_async(), abort.aborted()).await {
      Either::Left(Ok(msg)) => msg,
      Either::Left(Err(_)) | Either::Right(()) => break,
    };
    match msg {
      MeshMsg::Query(query) => {
        let RegionQueryMsg { req, budget, reply } = *query;
        let reply_slot = Rc::new(RefCell::new(Some(reply)));
        let task_slot = Rc::clone(&reply_slot);
        let spawn_cache = Rc::clone(&cache);
        let spawn_recent = Rc::clone(&recent);
        let spawn_flight = Rc::clone(&flight);
        let spawn_infra = Rc::clone(&infra_tx);
        let task_abort = abort.clone();
        let task = async move {
          let Some(reply) = task_slot.borrow_mut().take() else {
            return;
          };
          serve_query(
            spawn_cache,
            spawn_recent,
            spawn_flight,
            spawn_infra,
            RegionQueryMsg {
              req,
              budget,
              reply,
            },
            task_abort,
          )
          .await;
        };
        match try_spawn_local(task) {
          Ok(handle) => handle.detach(),
          Err(_) => {
            if let Some(reply) = reply_slot.borrow_mut().take() {
              let _ = reply.send(Err(KvError::RegionError(
                "region mesh shard query spawn failed",
              )));
            }
          }
        }
      }
      MeshMsg::InvalidateRegion { id } => {
        cache.borrow_mut().invalidate_region(id);
        recent.borrow_mut().clear();
      }
      MeshMsg::InvalidateRange { start, end } => {
        cache.borrow_mut().invalidate_range(&start, &end);
        recent.borrow_mut().clear();
      }
    }
  }
}

async fn serve_query(
  cache: Rc<RefCell<L2RouteCache>>,
  recent: RecentRespMap,
  flight: Rc<SingleFlight<Vec<u8>>>,
  infra_tx: InfraTx,
  query: RegionQueryMsg,
  abort: AbortToken,
) {
  let RegionQueryMsg {
    req,
    budget,
    reply,
  } = query;
  if reply.is_closed() {
    return;
  }
  if let Err(flow) = precheck(budget, Instant::now(), Some(&abort)) {
    let _ = reply.send(Err(map_flow(flow)));
    return;
  }
  if let Some(resp) = cache.borrow().lookup(&req) {
    let _ = reply.send(Ok(resp));
    return;
  }
  let key = flight_key(&req);
  let mut waited = false;
  loop {
    if reply.is_closed() {
      return;
    }
    if let Err(flow) = precheck(budget, Instant::now(), Some(&abort)) {
      let _ = reply.send(Err(map_flow(flow)));
      return;
    }
    if let Some(resp) = cache.borrow().lookup(&req) {
      let _ = reply.send(Ok(resp));
      return;
    }
    if waited
      && let Some(resp) = recent.borrow().get(&key).cloned()
    {
      let _ = reply.send(Ok(resp));
      return;
    }
    if let Some(lead) = flight.enter(key.clone()) {
      recent.borrow_mut().remove(&key);
      let result = fetch_remote(&infra_tx, req.clone(), budget, &abort).await;
      if let Ok(resp) = &result {
        recent.borrow_mut().insert(key.clone(), resp.clone());
        cache.borrow_mut().insert_response(resp);
      }
      drop(lead);
      let _ = reply.send(result);
      return;
    }
    match with_budget(flight.wait(&key), budget, Instant::now(), Some(&abort)).await {
      Ok(()) => waited = true,
      Err(flow) => {
        let _ = reply.send(Err(map_flow(flow)));
        return;
      }
    }
  }
}

async fn fetch_remote(
  infra_tx: &InfraTx,
  req: pdpb::QueryRegionRequest,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> KvResult<pdpb::QueryRegionResponse> {
  let (reply, mut reply_rx) = oneshot::channel();
  let send = async {
    let mut tx = infra_tx.lock().await;
    tx.send(RouteFetchMsg { req, budget, reply }).await
  };
  match with_budget(send, budget, Instant::now(), Some(abort)).await {
    Ok(Ok(())) => {}
    Ok(Err(_)) => return Err(KvError::RegionError("region mesh infra closed")),
    Err(flow) => return Err(map_flow(flow)),
  }
  match with_budget(&mut reply_rx, budget, Instant::now(), Some(abort)).await {
    Ok(Ok(Ok(resp))) => Ok(resp),
    Ok(Ok(Err(error))) => Err(error),
    Ok(Err(_)) => Err(KvError::RegionError("region mesh fetch reply closed")),
    Err(flow) => Err(map_flow(flow)),
  }
}

/// Raw per-core parts of one route mesh before thread-local installation.
struct RegionMeshNodeParts {
  row: Vec<Option<ShardTx>>,
  mux: Mux<spsc::Ring<MeshMsg>>,
  infra_tx: AsyncTx<spsc::Ring<RouteFetchMsg>>,
}

/// Builds the mesh service and per-core raw SPSC endpoints.
fn build_region_parts(
  worker_cnt: usize,
) -> KvResult<(RegionMeshService, Vec<RegionMeshNodeParts>)> {
  if worker_cnt == 0 {
    return Err(KvError::RegionError("region mesh needs at least one worker"));
  }
  let cap = REGION_MESH_RING_CAP;
  let mut mux_li: Vec<Mux<spsc::Ring<MeshMsg>>> = (0..worker_cnt)
    .map(|_| Mux::<spsc::Ring<MeshMsg>>::new())
    .collect();
  let mut tx_matrix: Vec<Vec<Option<ShardTx>>> = (0..worker_cnt)
    .map(|_| (0..worker_cnt).map(|_| None).collect())
    .collect();
  for (from, row) in tx_matrix.iter_mut().enumerate() {
    for (to, cell) in row.iter_mut().enumerate() {
      if from == to {
        continue;
      }
      let Some(mux) = mux_li.get_mut(to) else {
        return Err(KvError::RegionError("region mesh shard missing"));
      };
      *cell = Some(mux.bounded_async_tx(cap));
    }
  }
  let mut infra_mux = Mux::<spsc::Ring<RouteFetchMsg>>::new();
  let mut infra_tx_li = Vec::with_capacity(worker_cnt);
  for _ in 0..worker_cnt {
    infra_tx_li.push(infra_mux.bounded_async_tx(cap));
  }
  let mut node_li = Vec::with_capacity(worker_cnt);
  let mut row_iter = tx_matrix.into_iter();
  let mut infra_iter = infra_tx_li.into_iter();
  for mux in mux_li {
    let Some(row) = row_iter.next() else {
      return Err(KvError::RegionError("region mesh sender row missing"));
    };
    let Some(infra_tx) = infra_iter.next() else {
      return Err(KvError::RegionError("region mesh infra sender missing"));
    };
    node_li.push(RegionMeshNodeParts {
      row,
      mux,
      infra_tx,
    });
  }
  Ok((RegionMeshService { mux: infra_mux }, node_li))
}

/// Builds the node route mesh endpoints for `worker_cnt` SQL worker cores.
pub(crate) fn build_region_mesh(
  worker_cnt: usize,
  l2_cap: usize,
) -> KvResult<(RegionMeshService, Vec<RegionMeshInstaller>)> {
  let (service, node_li) = build_region_parts(worker_cnt)?;
  let mut installers = Vec::with_capacity(worker_cnt);
  for (self_idx, parts) in node_li.into_iter().enumerate() {
    let cap = l2_cap.max(1);
    installers.push(Box::new(move || {
      let abort = AbortSource::new();
      let cache = Rc::new(RefCell::new(L2RouteCache::new(cap)));
      let recent = Rc::new(RefCell::new(BTreeMap::new()));
      let flight = Rc::new(SingleFlight::new());
      let infra_tx = Rc::new(Mutex::new(parts.infra_tx));
      let local = Rc::new(LocalShard {
        cache: Rc::clone(&cache),
        recent: Rc::clone(&recent),
        flight: Rc::clone(&flight),
        infra_tx: Rc::clone(&infra_tx),
        abort: abort.token(),
      });
      let tx_li: Rc<Vec<ShardTxSlot>> = Rc::new(
        parts
          .row
          .into_iter()
          .map(|slot| slot.map(Mutex::new))
          .collect(),
      );
      let control = Rc::new(ControlQueue::new(Rc::clone(&tx_li)));
      let handle = Rc::new(RegionRouteMesh {
        worker_cnt,
        self_idx,
        tx_li,
        control,
        local,
      });
      let token = abort.token();
      let task = serve_shard(parts.mux, cache, recent, flight, infra_tx, token);
      let Ok(task) = try_spawn_local(task) else {
        // Without a local executor the worker keeps using its local PD route
        // fallback instead of crashing the process.
        return;
      };
      task.detach();
      install_region_mesh(handle, abort);
    }) as RegionMeshInstaller);
  }
  Ok((service, installers))
}

/// Builds a service starter closure and worker installers for topology wiring.
pub(crate) fn build_region_mesh_endpoints(
  worker_cnt: usize,
  l2_cap: usize,
) -> KvResult<RegionMeshEndpoints> {
  let (service, installers) = build_region_mesh(worker_cnt, l2_cap)?;
  let starter = Box::new(move |pd: Rc<PdClient>, abort: AbortToken| {
    let task = service.run(pd, abort);
    match try_spawn_local(task) {
      Ok(handle) => handle.detach(),
      Err(_) => {
        // Without a local executor the service future drops here, closing the
        // shard rings so route queries fail fast instead of blocking.
      }
    }
  });
  Ok((starter, installers))
}

/// Test handle set for one in-runtime route mesh.
#[doc(hidden)]
pub type RegionMeshTestParts = (RegionMeshService, Vec<Rc<RegionRouteMesh>>, Vec<AbortSource>);

/// Builds independent shard handles in one runtime for mesh unit tests.
#[doc(hidden)]
pub fn build_region_mesh_test(worker_cnt: usize, l2_cap: usize) -> KvResult<RegionMeshTestParts> {
  let (service, node_li) = build_region_parts(worker_cnt)?;
  let mut handles = Vec::with_capacity(worker_cnt);
  let mut aborts = Vec::with_capacity(worker_cnt);
  for (self_idx, parts) in node_li.into_iter().enumerate() {
    let abort = AbortSource::new();
    let cache = Rc::new(RefCell::new(L2RouteCache::new(l2_cap.max(1))));
    let recent = Rc::new(RefCell::new(BTreeMap::new()));
    let flight = Rc::new(SingleFlight::new());
    let infra_tx = Rc::new(Mutex::new(parts.infra_tx));
    let local = Rc::new(LocalShard {
      cache: Rc::clone(&cache),
      recent: Rc::clone(&recent),
      flight: Rc::clone(&flight),
      infra_tx: Rc::clone(&infra_tx),
      abort: abort.token(),
    });
    let tx_li: Rc<Vec<ShardTxSlot>> = Rc::new(
      parts
        .row
        .into_iter()
        .map(|slot| slot.map(Mutex::new))
        .collect(),
    );
    let control = Rc::new(ControlQueue::new(Rc::clone(&tx_li)));
    let handle = Rc::new(RegionRouteMesh {
      worker_cnt,
      self_idx,
      tx_li,
      control,
      local,
    });
    let token = abort.token();
    let task = try_spawn_local(serve_shard(
      parts.mux, cache, recent, flight, infra_tx, token,
    ))
    .map_err(|_| KvError::RegionError("spawn shard"))?;
    task.detach();
    handles.push(handle);
    aborts.push(abort);
  }
  Ok((service, handles, aborts))
}
