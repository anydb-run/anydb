//! Node-level two-level region route mesh over lock-free SPSC rings.
//!
//! Every SQL worker core keeps a compact L1 [`LocalRegionCache`] for hot hits.
//! A miss or stale split is routed by the queried key to one hash shard whose
//! L2 table on the owning core coalesces duplicate cold lookups through a
//! shard-local [`SingleFlight`] before the Infra core issues one PD
//! `QueryRegion` per batch. Updates and invalidations are broadcast over the
//! same ordered rings so stale routes cannot survive a split.

use core::{future::Future, ops::Bound};
use std::{
  cell::RefCell,
  collections::BTreeMap,
  hash::Hasher,
  rc::Rc,
  time::Instant,
};

use anydb_base::{FlowError, SingleFlight, TimeoutBudget, precheck, with_budget};
use anydb_kv_proto::{metapb, pdpb};
use anydb_tuple::encode_memcmp;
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
use ihash::{HashMap, HashMapExt, IHasher};

use super::{RegionMeta, recover::decode_region_bound};
use crate::{
  error::{KvError, KvResult},
  pd::PdClient,
};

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
  Upsert { entry: Box<pdpb::RegionResponse> },
  InvalidateRegion { id: u64 },
  InvalidateRange { start: Vec<u8>, end: Vec<u8> },
}

type ShardTx = AsyncTx<spsc::Ring<MeshMsg>>;
type ShardTxSlot = Option<Mutex<ShardTx>>;
type InfraTx = Rc<Mutex<AsyncTx<spsc::Ring<RouteFetchMsg>>>>;
type RegionMeshMount = (Rc<RegionRouteMesh>, AbortSource);
type RegionMeshStarter = Box<dyn FnOnce(Rc<PdClient>, AbortToken) + Send>;
type RegionMeshEndpoints = (RegionMeshStarter, Vec<RegionMeshInstaller>);

/// One L2 route entry decoded for comparisons and kept in PD wire shape.
struct L2Entry {
  id: u64,
  start: Vec<u8>,
  end: Vec<u8>,
  raw: pdpb::RegionResponse,
}

impl L2Entry {
  fn overlaps(&self, start: &[u8], end: &[u8]) -> bool {
    let upper_ok = self.end.is_empty() || start < self.end.as_slice();
    let lower_ok = end.is_empty() || self.start.as_slice() < end;
    upper_ok && lower_ok
  }

  fn ready(&self) -> bool {
    self
      .raw
      .leader
      .as_ref()
      .is_some_and(|peer| peer.store_id != 0)
  }
}

/// Bounded L2 route table owned by one shard core.
struct L2RouteCache {
  cap: usize,
  map: BTreeMap<Vec<u8>, L2Entry>,
  by_id: HashMap<u64, Vec<u8>>,
}

impl L2RouteCache {
  fn new(cap: usize) -> Self {
    Self {
      cap: cap.max(1),
      map: BTreeMap::new(),
      by_id: HashMap::new(),
    }
  }

  fn remove_id(&mut self, id: u64) {
    if let Some(start) = self.by_id.remove(&id)
      && self.map.get(start.as_slice()).is_some_and(|entry| entry.id == id)
    {
      self.map.remove(start.as_slice());
    }
  }

  fn evict_to_capacity(&mut self) {
    while self.map.len() > self.cap {
      let Some((_, entry)) = self.map.pop_first() else {
        break;
      };
      if self.by_id.get(&entry.id).is_some_and(|start| start == &entry.start) {
        self.by_id.remove(&entry.id);
      }
    }
  }

  fn insert_entry(&mut self, entry: L2Entry) {
    if !entry.ready() {
      self.remove_id(entry.id);
      return;
    }
    if let Some(old_start) = self.by_id.get(&entry.id).cloned() {
      if let Some(old) = self.map.get(old_start.as_slice()) {
        let new_epoch = entry
          .raw
          .region
          .as_ref()
          .and_then(|region| region.region_epoch);
        let old_epoch = old.raw.region.as_ref().and_then(|region| region.region_epoch);
        if let (Some(new), Some(old)) = (new_epoch, old_epoch)
          && (new.version < old.version
            || (new.version == old.version && new.conf_ver < old.conf_ver))
        {
          return;
        }
      }
      if self.map.get(old_start.as_slice()).is_some_and(|old| old.id == entry.id) {
        self.map.remove(old_start.as_slice());
      }
      self.by_id.remove(&entry.id);
    }
    let stale_key_li = self
      .map
      .iter()
      .filter(|(_, old)| old.id != entry.id && old.overlaps(&entry.start, &entry.end))
      .map(|(key, _)| key.clone())
      .collect::<Vec<_>>();
    for key in stale_key_li {
      if let Some(old) = self.map.remove(key.as_slice()) {
        self.by_id.remove(&old.id);
      }
    }
    self.by_id.insert(entry.id, entry.start.clone());
    self.map.insert(entry.start.clone(), entry);
    self.evict_to_capacity();
  }

  fn insert_response(&mut self, resp: &pdpb::QueryRegionResponse) {
    for entry in resp.regions_by_id.values() {
      if let Some(decoded) = decode_entry(entry) {
        self.insert_entry(decoded);
      }
    }
  }

  fn upsert(&mut self, entry: pdpb::RegionResponse) {
    if let Some(decoded) = decode_entry(&entry) {
      self.insert_entry(decoded);
    } else if let Some(id) = entry.region.as_ref().map(|region| region.id) {
      self.remove_id(id);
    }
  }

  fn invalidate_region(&mut self, id: u64) {
    self.remove_id(id);
  }

  fn invalidate_range(&mut self, start: &[u8], end: &[u8]) {
    let stale = self
      .map
      .iter()
      .filter(|(_, entry)| entry.overlaps(start, end))
      .map(|(key, _)| key.clone())
      .collect::<Vec<_>>();
    for key in stale {
      if let Some(entry) = self.map.remove(key.as_slice()) {
        self.by_id.remove(&entry.id);
      }
    }
  }

  fn lookup_id(&self, id: u64) -> Option<&L2Entry> {
    let start = self.by_id.get(&id)?;
    self.map.get(start.as_slice()).filter(|entry| entry.ready())
  }

  fn covering(&self, key: &[u8]) -> Option<&L2Entry> {
    let (_, entry) = self.map.range::<[u8], _>((Bound::Unbounded, Bound::Included(key))).next_back()?;
    if entry.end.is_empty() || key < entry.end.as_slice() {
      entry.ready().then_some(entry)
    } else {
      None
    }
  }

  fn before(&self, key: &[u8]) -> Option<&L2Entry> {
    let (_, entry) = self.map.range::<[u8], _>((Bound::Unbounded, Bound::Excluded(key))).next_back()?;
    let covers = entry.end.is_empty() || key <= entry.end.as_slice();
    (covers && entry.ready()).then_some(entry)
  }

  /// Resolves one PD query entirely from the node L2 table when possible.
  fn lookup(&self, req: &pdpb::QueryRegionRequest) -> Option<pdpb::QueryRegionResponse> {
    if req.key_li.is_empty() && req.prev_key_li.is_empty() && req.id_li.is_empty() {
      return None;
    }
    let mut resp = pdpb::QueryRegionResponse::default();
    for raw in &req.key_li {
      let key = decode_region_bound(raw).ok()?;
      let entry = self.covering(&key)?;
      resp.key_id_map.push(entry.id);
      resp
        .regions_by_id
        .entry(entry.id)
        .or_insert_with(|| entry.raw.clone());
    }
    for raw in &req.prev_key_li {
      let key = decode_region_bound(raw).ok()?;
      let entry = self.before(&key)?;
      resp.prev_key_id_map.push(entry.id);
      resp
        .regions_by_id
        .entry(entry.id)
        .or_insert_with(|| entry.raw.clone());
    }
    for &id in &req.id_li {
      let entry = self.lookup_id(id)?;
      resp
        .regions_by_id
        .entry(entry.id)
        .or_insert_with(|| entry.raw.clone());
    }
    Some(resp)
  }
}

/// Decodes one raw PD region entry into an L2 resident.
fn decode_entry(entry: &pdpb::RegionResponse) -> Option<L2Entry> {
  let region = entry.region.as_ref()?;
  let start = decode_region_bound(&region.start_key).ok()?;
  let end = decode_region_bound(&region.end_key).ok()?;
  Some(L2Entry {
    id: region.id,
    start,
    end,
    raw: entry.clone(),
  })
}

/// Encodes one decoded [`RegionMeta`] back into the PD response wire shape.
fn region_response(meta: &RegionMeta) -> Option<pdpb::RegionResponse> {
  let encode_bound = |key: &[u8]| -> Vec<u8> {
    if key.is_empty() {
      return Vec::new();
    }
    let mut out = Vec::with_capacity(key.len() + key.len() / 8 + 9);
    encode_memcmp(key, &mut out);
    out
  };
  let bucket = meta.bucket.as_ref().map(|bucket| {
    let key_li = bucket
      .key_li
      .iter()
      .map(|key| {
        if key.is_empty() {
          Vec::new()
        } else {
          let mut out = Vec::with_capacity(key.len() + key.len() / 8 + 9);
          encode_memcmp(key, &mut out);
          out
        }
      })
      .collect();
    metapb::Buckets {
      region_id: meta.id,
      version: bucket.version,
      key_li,
      stat: None,
      period_in_ms: 0,
    }
  });
  let region = metapb::Region {
    id: meta.id,
    start_key: encode_bound(&meta.start_key),
    end_key: encode_bound(&meta.end_key),
    region_epoch: Some(meta.epoch),
    peer_li: meta.peer_li.clone(),
    ..Default::default()
  };
  Some(pdpb::RegionResponse {
    region: Some(region),
    leader: meta.leader,
    down_peer_li: Vec::new(),
    pending_peer_li: Vec::new(),
    bucket,
  })
}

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

/// Worker-core endpoint of the two-level region route mesh.
pub(crate) struct RegionRouteMesh {
  worker_cnt: usize,
  tx_li: Vec<ShardTxSlot>,
}

impl RegionRouteMesh {
  /// Sends one control message to the shard owning `owner` without blocking.
  fn try_send_control(&self, owner: usize, msg: MeshMsg) -> bool {
    let Some(slot) = self.tx_li.get(owner).and_then(Option::as_ref) else {
      return false;
    };
    let Ok(tx) = slot.try_lock() else {
      return false;
    };
    tx.try_send(msg).is_ok()
  }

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

  pub(crate) fn broadcast_upsert(&self, meta: &RegionMeta) {
    let Some(entry) = region_response(meta) else {
      return;
    };
    for owner in 0..self.worker_cnt {
      let _ = self.try_send_control(
        owner,
        MeshMsg::Upsert {
          entry: Box::new(entry.clone()),
        },
      );
    }
  }

  pub(crate) fn broadcast_region(&self, id: u64) {
    for owner in 0..self.worker_cnt {
      let _ = self.try_send_control(owner, MeshMsg::InvalidateRegion { id });
    }
  }

  pub(crate) fn broadcast_range(&self, start: &[u8], end: &[u8]) {
    for owner in 0..self.worker_cnt {
      let _ = self.try_send_control(
        owner,
        MeshMsg::InvalidateRange {
          start: start.to_vec(),
          end: end.to_vec(),
        },
      );
    }
  }

  /// Node-level QueryRegion proxy: L1 miss routes to one hash shard and only a
  /// shard miss reaches the Infra core's single PD `QueryRegion` stream.
  pub(crate) async fn query_region_with(
    &self,
    req: pdpb::QueryRegionRequest,
    budget: TimeoutBudget,
  ) -> KvResult<pdpb::QueryRegionResponse> {
    let owner = shard_of(self.worker_cnt, &req);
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
pub(crate) trait RouteQuerySource: Clone + 'static {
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
pub(crate) struct RegionMeshService {
  mux: Mux<spsc::Ring<RouteFetchMsg>>,
}

impl RegionMeshService {
  /// Issues one PD `QueryRegion` per shard miss until aborted.
  pub(crate) async fn run<S: RouteQuerySource>(mut self, source: S, abort: AbortToken) {
    loop {
      match select(self.mux.recv_async(), abort.aborted()).await {
        Either::Left(Ok(msg)) => {
          if msg.reply.is_closed() {
            continue;
          }
          let task_source = source.clone();
          let task_abort = abort.clone();
          if let Ok(handle) = try_spawn_local(async move {
            if msg.reply.is_closed() || task_abort.is_aborted() {
              let _ = msg.reply.send(Err(KvError::Flow(FlowError::Canceled)));
              return;
            }
            let result = task_source.query_region_with(msg.req, msg.budget).await;
            let _ = msg.reply.send(result);
          }) {
            handle.detach();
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
        let spawn_cache = Rc::clone(&cache);
        let spawn_flight = Rc::clone(&flight);
        let spawn_infra = Rc::clone(&infra_tx);
        let task_abort = abort.clone();
        if let Ok(handle) = try_spawn_local(async move {
          serve_query(spawn_cache, spawn_flight, spawn_infra, *query, task_abort).await;
        }) {
          handle.detach();
        }
      }
      MeshMsg::Upsert { entry } => cache.borrow_mut().upsert(*entry),
      MeshMsg::InvalidateRegion { id } => cache.borrow_mut().invalidate_region(id),
      MeshMsg::InvalidateRange { start, end } => {
        cache.borrow_mut().invalidate_range(&start, &end);
      }
    }
  }
}

async fn serve_query(
  cache: Rc<RefCell<L2RouteCache>>,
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
  if let Some(resp) = cache.borrow().lookup(&req) {
    let _ = reply.send(Ok(resp));
    return;
  }
  let key = flight_key(&req);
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
    if let Some(lead) = flight.enter(key.clone()) {
      let result = fetch_remote(&infra_tx, req.clone(), budget, &abort).await;
      if let Ok(resp) = &result {
        cache.borrow_mut().insert_response(resp);
      }
      drop(lead);
      let _ = reply.send(result);
      return;
    }
    match with_budget(flight.wait(&key), budget, Instant::now(), Some(&abort)).await {
      Ok(()) => {}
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
  for row in &mut tx_matrix {
    for (to, cell) in row.iter_mut().enumerate() {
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
  for parts in node_li {
    let cap = l2_cap.max(1);
    installers.push(Box::new(move || {
      let tx_li = parts.row.into_iter().map(|slot| slot.map(Mutex::new)).collect();
      let handle = Rc::new(RegionRouteMesh { worker_cnt, tx_li });
      let abort = AbortSource::new();
      let cache = Rc::new(RefCell::new(L2RouteCache::new(cap)));
      let flight = Rc::new(SingleFlight::new());
      let infra_tx = Rc::new(Mutex::new(parts.infra_tx));
      let token = abort.token();
      if let Ok(task) = try_spawn_local(serve_shard(
        parts.mux,
        cache,
        flight,
        infra_tx,
        token,
      )) {
        task.detach();
      }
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
    if let Ok(handle) = try_spawn_local(service.run(pd, abort)) {
      handle.detach();
    }
  });
  Ok((starter, installers))
}

/// Test handle set for one in-runtime route mesh.
#[cfg(test)]
type RegionMeshTestParts = (RegionMeshService, Vec<Rc<RegionRouteMesh>>, Vec<AbortSource>);

/// Builds independent shard handles in one runtime for mesh unit tests.
#[cfg(test)]
fn build_region_mesh_test(worker_cnt: usize, l2_cap: usize) -> KvResult<RegionMeshTestParts> {
  let (service, node_li) = build_region_parts(worker_cnt)?;
  let mut handles = Vec::with_capacity(worker_cnt);
  let mut aborts = Vec::with_capacity(worker_cnt);
  for parts in node_li {
    let tx_li = parts.row.into_iter().map(|slot| slot.map(Mutex::new)).collect();
    let handle = Rc::new(RegionRouteMesh { worker_cnt, tx_li });
    let abort = AbortSource::new();
    let cache = Rc::new(RefCell::new(L2RouteCache::new(l2_cap.max(1))));
    let flight = Rc::new(SingleFlight::new());
    let infra_tx = Rc::new(Mutex::new(parts.infra_tx));
    let token = abort.token();
    let task = try_spawn_local(serve_shard(parts.mux, cache, flight, infra_tx, token))
      .map_err(|_| KvError::RegionError("spawn shard"))?;
    task.detach();
    handles.push(handle);
    aborts.push(abort);
  }
  Ok((service, handles, aborts))
}

#[cfg(test)]
#[path = "mesh_tests.rs"]
mod tests;
