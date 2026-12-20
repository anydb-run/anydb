//! Lock-free sharded client-side coprocessor cache over per-core SPSC rings.
//!
//! Each worker core owns one `!Send` `Rc<RefCell<CoprCache>>` shard sized to
//! `total_budget / worker_cnt`. Lookups and cache fills are routed by
//! `CoprCache::shard_of(region_id, key, worker_cnt)`: requests owned by the
//! local core bypass the mesh completely, while remote requests travel over
//! dedicated lock-free `hio::chan::spsc` rings multiplexed into each shard's
//! `Mux` service task.

use std::{cell::RefCell, rc::Rc};

use anydb_kv_proto::coprocessor;
use hio::{
  Either,
  chan::{
    AsyncTx, Mux, TrySendErr,
    oneshot::{self, OneshotTx},
    spsc,
  },
  select,
  sync::{AbortSource, AbortToken, Mutex},
  try_spawn_local,
};

use crate::{
  copr::{CoprCache, CoprCacheCfg, CoprCachePageRange, CoprCacheProbe, CoprCacheStat, CoprCacheValue},
  error::{KvError, KvResult},
};

/// Depth of each directed worker-to-worker coprocessor cache SPSC ring.
const COPR_CACHE_RING_CAP: usize = 256;

/// Directed SPSC sender delivering messages to one remote shard core.
type ShardTx = AsyncTx<spsc::Ring<CoprCacheMsg>>;
/// Single-core serialized slot guarding one remote shard sender.
type ShardTxSlot = Option<Mutex<ShardTx>>;
/// Matrix row of outbound SPSC senders for one core.
type ShardTxRow = Vec<Option<ShardTx>>;

/// Installer closure moving one core's cache shard endpoint onto its thread.
pub(crate) type CoprCacheInstaller = Box<dyn FnOnce() + Send>;

/// `Send` wire representation of one cached coprocessor value crossing cores.
struct CoprCacheEntryWire {
  data: Box<[u8]>,
  timestamp: u64,
  region_id: u64,
  region_data_version: u64,
  keys_read: u64,
  page_range: Option<CoprCachePageRange>,
}

impl CoprCacheEntryWire {
  fn from_local(value: &CoprCacheValue) -> Self {
    Self {
      data: value.data.as_ref().into(),
      timestamp: value.timestamp,
      region_id: value.region_id,
      region_data_version: value.region_data_version,
      keys_read: value.keys_read,
      page_range: value.page_range.clone(),
    }
  }

  fn into_local(self) -> CoprCacheValue {
    CoprCacheValue {
      data: Rc::from(self.data),
      timestamp: self.timestamp,
      region_id: self.region_id,
      region_data_version: self.region_data_version,
      keys_read: self.keys_read,
      page_range: self.page_range,
    }
  }
}

/// Request message routed over a directed SPSC ring to the owning shard core.
enum CoprCacheMsg {
  Get {
    key: Box<[u8]>,
    region_id: u64,
    start_ts: u64,
    paging: bool,
    range_start: Vec<u8>,
    range_end: Vec<u8>,
    reply: OneshotTx<Option<CoprCacheEntryWire>>,
  },
  Put {
    key: Box<[u8]>,
    value: CoprCacheEntryWire,
    reply: OneshotTx<u64>,
  },
}

/// Per-core handle owning one local cache shard plus senders to remote shards.
pub(crate) struct ShardedCoprCache {
  total_cfg: CoprCacheCfg,
  shard_cfg: CoprCacheCfg,
  self_idx: usize,
  worker_cnt: usize,
  local: Rc<RefCell<CoprCache>>,
  tx_li: Vec<ShardTxSlot>,
  abort: AbortSource,
}

thread_local! {
  /// Sharded coprocessor cache installed on the current SQL worker core.
  static SHARDED_COPR_CACHE: RefCell<Option<Rc<ShardedCoprCache>>> =
    const { RefCell::new(None) };
}

/// Returns the thread-local sharded cache when installed with the same node config.
pub(crate) fn current_sharded_cache(cfg: CoprCacheCfg) -> Option<Rc<ShardedCoprCache>> {
  SHARDED_COPR_CACHE.with(|slot| {
    let borrowed = slot.borrow();
    borrowed
      .as_ref()
      .filter(|cache| cache.total_cfg == cfg && cache.is_active())
      .cloned()
  })
}

/// Stops the local shard service task and clears the thread-local handle.
pub(crate) fn clear_sharded_cache() {
  let removed = SHARDED_COPR_CACHE.with(|slot| slot.borrow_mut().take());
  if let Some(cache) = removed {
    cache.abort.abort();
  }
}

/// Builds one installer closure per SQL worker core for a lock-free cache mesh.
///
/// The coordinator creates every directed SPSC ring up front and hands one
/// closure to each worker core. Calling the closure inside that worker's `hio`
/// runtime creates its `!Send` shard and spawns the local `Mux` service task.
pub(crate) fn build_copr_cache_mesh(
  total_cfg: CoprCacheCfg,
  worker_cnt: usize,
) -> KvResult<Vec<CoprCacheInstaller>> {
  if !total_cfg.is_active() || worker_cnt == 0 {
    return Ok(Vec::new());
  }
  let shard_cfg = total_cfg.per_shard(worker_cnt);
  if worker_cnt == 1 {
    let installer: CoprCacheInstaller = Box::new(move || {
      install_local(total_cfg, shard_cfg, 0, 1, Vec::new(), None);
    });
    return Ok(vec![installer]);
  }
  let mut mux_li: Vec<Mux<spsc::Ring<CoprCacheMsg>>> = (0..worker_cnt)
    .map(|_| Mux::<spsc::Ring<CoprCacheMsg>>::new())
    .collect();
  let mut tx_matrix: Vec<ShardTxRow> = (0..worker_cnt)
    .map(|_| (0..worker_cnt).map(|_| None).collect())
    .collect();
  for (from, row) in tx_matrix.iter_mut().enumerate() {
    for (to, cell) in row.iter_mut().enumerate() {
      if from == to {
        continue;
      }
      let Some(mux) = mux_li.get_mut(to) else {
        return Err(KvError::Coprocessor("copr cache mesh target index missing"));
      };
      *cell = Some(mux.bounded_async_tx(COPR_CACHE_RING_CAP));
    }
  }
  let mut out = Vec::with_capacity(worker_cnt);
  for (self_idx, (tx_li, mux)) in tx_matrix.into_iter().zip(mux_li).enumerate() {
    let installer: CoprCacheInstaller = Box::new(move || {
      install_local(total_cfg, shard_cfg, self_idx, worker_cnt, tx_li, Some(mux));
    });
    out.push(installer);
  }
  Ok(out)
}

/// Installs one shard on the calling worker core and starts its `Mux` server task.
fn install_local(
  total_cfg: CoprCacheCfg,
  shard_cfg: CoprCacheCfg,
  self_idx: usize,
  worker_cnt: usize,
  tx_li: ShardTxRow,
  mux: Option<Mux<spsc::Ring<CoprCacheMsg>>>,
) {
  clear_sharded_cache();
  let local = Rc::new(RefCell::new(CoprCache::new(shard_cfg)));
  let abort = AbortSource::new();
  if let Some(mux) = mux {
    let stop = abort.token();
    let shard = Rc::clone(&local);
    let _ = try_spawn_local(serve_shard(shard, mux, stop));
  }
  let tx_li = tx_li
    .into_iter()
    .map(|slot| slot.map(Mutex::new))
    .collect();
  let handle = Rc::new(ShardedCoprCache {
    total_cfg,
    shard_cfg,
    self_idx,
    worker_cnt,
    local,
    tx_li,
    abort,
  });
  SHARDED_COPR_CACHE.with(|slot| {
    *slot.borrow_mut() = Some(handle);
  });
}

/// Services incoming remote shard lookups and fills until aborted or closed.
async fn serve_shard(
  cache: Rc<RefCell<CoprCache>>,
  mut mux: Mux<spsc::Ring<CoprCacheMsg>>,
  stop: AbortToken,
) {
  loop {
    match select(stop.aborted(), mux.recv_async()).await {
      Either::Left(()) | Either::Right(Err(_)) => break,
      Either::Right(Ok(msg)) => handle_msg(&cache, msg),
    }
  }
}

/// Applies one remote message against this core's exclusive cache shard.
fn handle_msg(cache: &RefCell<CoprCache>, msg: CoprCacheMsg) {
  match msg {
    CoprCacheMsg::Get {
      key,
      region_id,
      start_ts,
      paging,
      range_start,
      range_end,
      reply,
    } => {
      let probe = CoprCacheProbe::query_probe(key, start_ts, paging, range_start, range_end);
      let found = cache
        .borrow_mut()
        .lookup_compatible(&probe, region_id)
        .map(|value| CoprCacheEntryWire::from_local(&value));
      let _ = reply.send(found);
    }
    CoprCacheMsg::Put { key, value, reply } => {
      let stat = cache.borrow_mut().insert(&key, value.into_local());
      let _ = reply.send(stat.evict);
    }
  }
}

impl ShardedCoprCache {
  /// Whether the shard configuration is active.
  #[inline]
  pub(crate) fn is_active(&self) -> bool {
    self.shard_cfg.is_active()
  }

  /// Node-wide total cache configuration.
  #[inline]
  pub(crate) const fn total_cfg(&self) -> CoprCacheCfg {
    self.total_cfg
  }

  /// Per-shard cache configuration (`total_cfg / worker_cnt`).
  #[inline]
  pub(crate) const fn shard_cfg(&self) -> CoprCacheCfg {
    self.shard_cfg
  }

  /// Cumulative counters recorded on this core's shard handle.
  #[inline]
  pub(crate) fn stat(&self) -> CoprCacheStat {
    self.local.borrow().stat()
  }

  /// Number of entries currently resident in this core's local shard.
  #[inline]
  pub(crate) fn local_len(&self) -> usize {
    self.local.borrow().len()
  }

  /// Prepares one request against its owning shard, bypassing the mesh locally.
  pub(crate) async fn prepare_async(
    &self,
    req: &mut coprocessor::Request,
    region_id: u64,
  ) -> CoprCacheProbe {
    let Some(probe) = CoprCache::prepare_probe(&self.shard_cfg, req) else {
      return CoprCacheProbe::inactive();
    };
    let Some(key) = probe.key() else {
      return CoprCacheProbe::inactive();
    };
    let owner = CoprCache::shard_of(region_id, key, self.worker_cnt);
    if self.worker_cnt <= 1 || owner == self.self_idx {
      let entry = self.local.borrow_mut().lookup_compatible(&probe, region_id);
      return CoprCache::finish_probe(req, probe, entry, owner, false);
    }
    let entry = self.remote_get(owner, &probe, region_id).await;
    CoprCache::finish_probe(req, probe, entry, owner, true)
  }

  /// Applies TiKV's cache reply and inserts admitted responses into the owner shard.
  pub(crate) async fn finish_async(
    &self,
    probe: &CoprCacheProbe,
    region_id: u64,
    resp: &mut coprocessor::Response,
  ) -> KvResult<CoprCacheStat> {
    if !probe.is_remote() {
      return self.local.borrow_mut().finish(probe, region_id, resp);
    }
    if resp.locked.is_some() || !resp.other_error.is_empty() {
      return Ok(CoprCacheStat::default());
    }
    if resp.is_cache_hit {
      let stat = CoprCache::apply_hit(probe, region_id, resp)?;
      self.local.borrow_mut().record_hit(stat);
      return Ok(stat);
    }
    let Some(key) = probe.key() else {
      return Ok(CoprCacheStat::default());
    };
    let Some(value) = CoprCache::admit_response(&self.shard_cfg, probe, region_id, resp) else {
      self.local.borrow_mut().record_miss(0, 0);
      return Ok(CoprCacheStat {
        miss: 1,
        ..CoprCacheStat::default()
      });
    };
    let write_byte = u64::try_from(value.data.len()).unwrap_or(u64::MAX);
    let (evict, recorded_byte) = match self.remote_put(probe.owner_shard(), key, value).await {
      Some(evict) => (evict, write_byte),
      None => (0, 0),
    };
    self.local.borrow_mut().record_miss(evict, recorded_byte);
    Ok(CoprCacheStat {
      miss: 1,
      evict,
      write_byte: recorded_byte,
      ..CoprCacheStat::default()
    })
  }

  async fn send_msg(&self, owner: usize, msg: CoprCacheMsg) -> bool {
    let Some(slot) = self.tx_li.get(owner).and_then(Option::as_ref) else {
      return false;
    };
    let mut tx = slot.lock().await;
    match tx.try_send(msg) {
      Ok(()) => true,
      Err(TrySendErr::Full(msg)) => tx.send(msg).await.is_ok(),
      Err(TrySendErr::Closed(_)) => false,
    }
  }

  async fn remote_get(
    &self,
    owner: usize,
    probe: &CoprCacheProbe,
    region_id: u64,
  ) -> Option<CoprCacheValue> {
    let key = probe.key()?;
    let (reply_tx, reply_rx) = oneshot::channel();
    let msg = CoprCacheMsg::Get {
      key: key.into(),
      region_id,
      start_ts: probe.start_ts(),
      paging: probe.paging(),
      range_start: probe.range_start().to_vec(),
      range_end: probe.range_end().to_vec(),
      reply: reply_tx,
    };
    if !self.send_msg(owner, msg).await {
      return None;
    }
    reply_rx.await.ok()?.map(CoprCacheEntryWire::into_local)
  }

  async fn remote_put(&self, owner: usize, key: &[u8], value: CoprCacheValue) -> Option<u64> {
    let (reply_tx, reply_rx) = oneshot::channel();
    let msg = CoprCacheMsg::Put {
      key: key.into(),
      value: CoprCacheEntryWire::from_local(&value),
      reply: reply_tx,
    };
    if !self.send_msg(owner, msg).await {
      return None;
    }
    reply_rx.await.ok()
  }
}

/// Client-side cache handle bound to either an isolated local cache or the core mesh.
#[derive(Clone)]
pub(crate) enum CoprCacheHandle {
  Local(Rc<RefCell<CoprCache>>),
  Sharded(Rc<ShardedCoprCache>),
}

impl CoprCacheHandle {
  #[inline]
  pub(crate) fn is_active(&self) -> bool {
    match self {
      Self::Local(cache) => cache.borrow().is_active(),
      Self::Sharded(cache) => cache.is_active(),
    }
  }

  #[inline]
  pub(crate) fn cfg(&self) -> CoprCacheCfg {
    match self {
      Self::Local(cache) => cache.borrow().cfg(),
      Self::Sharded(cache) => cache.total_cfg(),
    }
  }

  #[inline]
  pub(crate) fn shard_cfg(&self) -> CoprCacheCfg {
    match self {
      Self::Local(cache) => cache.borrow().cfg(),
      Self::Sharded(cache) => cache.shard_cfg(),
    }
  }

  #[inline]
  pub(crate) fn stat(&self) -> CoprCacheStat {
    match self {
      Self::Local(cache) => cache.borrow().stat(),
      Self::Sharded(cache) => cache.stat(),
    }
  }

  #[inline]
  pub(crate) fn local_len(&self) -> usize {
    match self {
      Self::Local(cache) => cache.borrow().len(),
      Self::Sharded(cache) => cache.local_len(),
    }
  }

  pub(crate) async fn prepare_async(
    &self,
    req: &mut coprocessor::Request,
    region_id: u64,
  ) -> CoprCacheProbe {
    match self {
      Self::Local(cache) => cache.borrow_mut().prepare(req, region_id),
      Self::Sharded(cache) => cache.prepare_async(req, region_id).await,
    }
  }

  pub(crate) async fn finish_async(
    &self,
    probe: &CoprCacheProbe,
    region_id: u64,
    resp: &mut coprocessor::Response,
  ) -> KvResult<CoprCacheStat> {
    match self {
      Self::Local(cache) => cache.borrow_mut().finish(probe, region_id, resp),
      Self::Sharded(cache) => cache.finish_async(probe, region_id, resp).await,
    }
  }
}
