//! Stateless, TiKV-backed HNSW index.
//!
//! The authoritative graph metadata, vectors, adjacency rows, tombstones and
//! the pending-merge queue all live under the index prefix in TiKV. Every node
//! can therefore serve a search or a merge without sharing memory with any
//! other node. The two [`BoundedLru`] caches are read-through only: a miss
//! reloads from TiKV at the same timestamp, so an evicted vector can never
//! disappear from a result set.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::Instant,
};

use anydb_base::{BoundedLru, TimeoutBudget, next_key, strinc};
use anydb_catalog::commit_mutation_li_at;
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode, ScanReq};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

/// Callback receiving one committed HNSW graph byte delta and its commit timestamp.
pub type HnswUsageSink = Rc<dyn Fn(i64, u64)>;

/// One logical key/value row observed by an HNSW scan.
type RowPair = (Vec<u8>, Vec<u8>);

use crate::{
  error::{Error, Result},
  hnsw::{
    codec::{
      ADJACENCY_TAG, DELTA_TAG, HANDLE_TAG, HnswConfig, HnswState, KvHnsw, META_TAG, REVERSE_TAG,
      STATE_TAG, TOMBSTONE_TAG, VECTOR_TAG, decode_adjacency, decode_vector,
    },
    metric::VectorMetric,
  },
  key::Handle,
};

mod mapping;
mod search;
mod usage;
mod write;

pub use mapping::HandleSpace;
use mapping::space_of;
pub use write::NodeWrite;

/// Default graph degree when the index has no persisted metadata yet.
pub const DEFAULT_HNSW_M: usize = 16;
/// Default construction beam when the index has no persisted metadata yet.
pub const DEFAULT_HNSW_EF_CONSTRUCTION: usize = 64;
/// Default maximum level when the index has no persisted metadata yet.
pub const DEFAULT_HNSW_MAX_LEVEL: usize = 12;
/// Page size of one streaming scan.
const SCAN_PAGE: u32 = 1_024;
/// Metrics label of internal vector search reads and writes.
const REQUEST_SOURCE: &str = "internal_hnsw";

/// One cached adjacency row.
type NeighborRc = Rc<[u64]>;

/// Key of one persisted adjacency row.
type AdjKey = (u8, u64);

/// In-batch adjacency rows keyed by level and node.
type AdjMap = HashMap<AdjKey, NodeAdj>;

/// One adjacency row staged by a merge before it is committed.
#[derive(Debug, Clone, Default)]
pub(super) struct NodeAdj {
  /// Sorted neighbors of this level.
  pub(super) neighbor_li: Vec<u64>,
}

impl NodeAdj {
  /// Stages one row without a vector payload.
  pub(super) fn plain(neighbor_li: Vec<u64>) -> Self {
    Self { neighbor_li }
  }
}

/// Adjacency cache keyed by `(level, node)`.
type UpperRow = BoundedLru<AdjKey, NeighborRc>;

/// Read-through cache of adjacency rows keyed by `(level, node)`.
pub struct UpperLayerCache {
  entry: UpperRow,
}

impl UpperLayerCache {
  /// Creates a cache with the given node capacity.
  pub fn new(cap: usize) -> Result<Self> {
    Ok(Self {
      entry: BoundedLru::with_reclaim(cap)
        .map_err(|_| Error::InvalidSpec("hnsw cache capacity"))?,
    })
  }

  /// Reads one cached neighbor list.
  #[inline]
  pub fn get(&self, level: u8, node: u64) -> Option<NeighborRc> {
    self.entry.get(&(level, node))
  }

  /// Inserts or refreshes one neighbor list.
  #[inline]
  pub fn insert(&self, level: u8, node: u64, neighbor_li: NeighborRc) {
    self.entry.insert((level, node), neighbor_li);
  }

  /// Drops one node.
  #[inline]
  pub fn remove(&self, level: u8, node: u64) -> Option<NeighborRc> {
    self.entry.remove(&(level, node))
  }

  /// Drops every level of one node.
  pub fn remove_node(&self, node: u64, top_level: usize) {
    for level in 0..=top_level {
      let Ok(level) = u8::try_from(level) else {
        break;
      };
      self.entry.remove(&(level, node));
    }
  }

  /// Drops every cached row.
  #[inline]
  pub fn clear(&self) {
    self.entry.clear();
  }

  /// Number of cached rows.
  #[inline]
  pub fn len(&self) -> usize {
    self.entry.len()
  }

  /// Whether the cache is empty.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.entry.is_empty()
  }
}

/// One vector index over a TiKV backend.
pub struct KvHnswIndex<B: KvClient> {
  backend: B,
  spec: KvHnsw,
  metric: VectorMetric,
  upper: UpperLayerCache,
  vector_cache: BoundedLru<u64, Rc<[f32]>>,
  /// Logical base prefix, `t{phys}_i{index}` unless the owner injected
  /// its own keyspace prefix.
  prefix: Vec<u8>,
  /// Build degree used when this writer creates the configuration row.
  m: usize,
  /// Build beam used when this writer creates the configuration row.
  ef_construction: usize,
  /// Last decoded configuration, so cleanup knows the level ceiling.
  config: Cell<Option<HnswConfig>>,
  /// Last observed graph epoch; a newer epoch invalidates both caches.
  epoch: Cell<u64>,
  /// Nodes this handle committed to the queue and has not drained yet.
  pending: HashSet<u64>,
  /// Handle bindings staged for the next vector write.
  pending_bind: mapping::PendingBind,
  /// Optional sink receiving committed graph byte deltas immediately.
  usage_sink: Option<HnswUsageSink>,
  /// Unreported signed byte delta of committed graph rows.
  usage_delta: Cell<i64>,
  /// Commit timestamp of the newest unreported graph write.
  usage_ts: Cell<u64>,
  /// Observed physical width of every key read by the current write attempt.
  observed_byte: RefCell<HashMap<Vec<u8>, u64>>,
}

/// One read snapshot plus the in-batch adjacency overlay of a merge.
#[derive(Clone, Copy)]
struct ReadCtx<'a> {
  ts: u64,
  budget: TimeoutBudget,
  overlay: Option<&'a AdjMap>,
  /// Bypass the read-through caches so a merge observes the snapshot exactly.
  refresh: bool,
}

impl ReadCtx<'_> {
  /// A plain read with no pending merge writes.
  const fn read(ts: u64, budget: TimeoutBudget) -> ReadCtx<'static> {
    ReadCtx {
      ts,
      budget,
      overlay: None,
      refresh: false,
    }
  }
}

/// Graph rows loaded for one node at one level.
#[derive(Debug, Clone, Default)]
struct NodeData {
  vector: Option<Rc<[f32]>>,
  neighbor_li: Option<Rc<[u64]>>,
  tombstone: bool,
}

impl<B: KvClient> KvHnswIndex<B> {
  /// Creates an index over `backend` with the given metric and cache capacity.
  pub fn new(backend: B, spec: KvHnsw, metric: VectorMetric, cache_cap: usize) -> Result<Self> {
    spec.validate()?;
    let prefix = spec.base_prefix()?;
    let usage_sink = usage::ambient_sink(&prefix);
    Ok(Self {
      backend,
      spec,
      metric,
      upper: UpperLayerCache::new(cache_cap)?,
      vector_cache: BoundedLru::with_reclaim(cache_cap)
        .map_err(|_| Error::InvalidSpec("hnsw vector cache capacity"))?,
      prefix,
      m: DEFAULT_HNSW_M,
      ef_construction: DEFAULT_HNSW_EF_CONSTRUCTION,
      config: Cell::new(None),
      epoch: Cell::new(0),
      pending: HashSet::new(),
      pending_bind: mapping::PendingBind::default(),
      usage_sink,
      usage_delta: Cell::new(0),
      usage_ts: Cell::new(0),
      observed_byte: RefCell::new(HashMap::new()),
    })
  }

  /// Replaces the SQL physical-table prefix with an owner-supplied logical
  /// keyspace prefix.
  ///
  /// A non-SQL engine (for example Valkey Search) passes `v{org}{db}V{ver}`
  /// so its graph rows live in its own org/GC domain instead of colliding
  /// with a SQL physical table id.
  pub fn with_logical_prefix(mut self, prefix: impl Into<Vec<u8>>) -> Result<Self> {
    let prefix = prefix.into();
    if prefix.is_empty() {
      return Err(Error::InvalidSpec("logical prefix must be non-empty"));
    }
    self.usage_sink = usage::ambient_sink(&prefix);
    self.prefix = prefix;
    Ok(self)
  }

  /// Sets the `M` and `ef_construction` parameters used when this writer
  /// creates the immutable configuration row.
  #[must_use]
  pub const fn with_hnsw_params(mut self, m: usize, ef_construction: usize) -> Self {
    self.m = m;
    self.ef_construction = ef_construction;
    self
  }

  /// Index location.
  #[inline]
  pub const fn spec(&self) -> &KvHnsw {
    &self.spec
  }

  /// Logical base prefix every row of this index lives under.
  #[inline]
  pub fn logical_prefix(&self) -> &[u8] {
    &self.prefix
  }

  /// Backend handle wrapped by this index.
  #[must_use]
  pub fn backend(&self) -> &B {
    &self.backend
  }

  /// Read-through adjacency cache of this index.
  ///
  /// Exposed so a caller can observe cache invalidation after a rewrite.
  #[inline]
  pub const fn upper(&self) -> &UpperLayerCache {
    &self.upper
  }

  /// Key `prefix || tag`.
  fn tag_key(&self, tag: u8) -> Vec<u8> {
    let mut key = Vec::with_capacity(self.prefix.len() + 1);
    key.extend_from_slice(&self.prefix);
    key.push(tag);
    key
  }

  /// Key `prefix || tag || u64_be(biject64(node))`.
  fn node_key(&self, tag: u8, node: u64) -> Vec<u8> {
    let mut key = self.tag_key(tag);
    key.extend_from_slice(&KvHnsw::scatter(node).to_be_bytes());
    key
  }

  /// Key `prefix || 'a' || level || u64_be(biject64(node))`.
  fn adjacency_key(&self, level: u8, node: u64) -> Vec<u8> {
    let mut key = self.tag_key(ADJACENCY_TAG);
    key.push(level);
    key.extend_from_slice(&KvHnsw::scatter(node).to_be_bytes());
    key
  }

  /// Prefix covering every adjacency row of one level.
  fn adjacency_level_prefix(&self, level: u8) -> Vec<u8> {
    let mut key = self.tag_key(ADJACENCY_TAG);
    key.push(level);
    key
  }

  /// Graph metadata row key.
  fn meta_key(&self) -> Vec<u8> {
    self.tag_key(META_TAG)
  }

  /// Mutable graph state row key.
  fn state_key(&self) -> Vec<u8> {
    self.tag_key(STATE_TAG)
  }

  /// One stored vector key.
  fn vector_key(&self, node: u64) -> Vec<u8> {
    self.node_key(VECTOR_TAG, node)
  }

  /// One tombstone key.
  fn tombstone_key(&self, node: u64) -> Vec<u8> {
    self.node_key(TOMBSTONE_TAG, node)
  }

  /// One pending-merge key.
  fn delta_key(&self, node: u64) -> Vec<u8> {
    self.node_key(DELTA_TAG, node)
  }

  /// Node-to-handle mapping key.
  fn handle_key(&self, node: u64) -> Vec<u8> {
    self.node_key(HANDLE_TAG, node)
  }

  /// Handle-to-node reverse mapping key.
  fn reverse_key(&self, handle: &Handle) -> Vec<u8> {
    self.reverse_key_raw(space_of(handle), &handle.encode_handle())
  }

  /// Reverse mapping key of one `(space, handle)` pair already split apart.
  ///
  /// Cleanup paths read the forward row as raw bytes and must address exactly
  /// the reverse row [`Self::reverse_key`] would build for the same handle.
  fn reverse_key_raw(&self, space: HandleSpace, raw: &[u8]) -> Vec<u8> {
    let mut key = self.tag_key(REVERSE_TAG);
    key.push(space.code());
    key.extend_from_slice(raw);
    key
  }

  /// Every pending-merge key lives under this prefix.
  fn delta_prefix(&self) -> Vec<u8> {
    self.tag_key(DELTA_TAG)
  }

  /// Reads the handle mapped to one node.
  pub async fn handle_of_node(&self, node: u64, budget: TimeoutBudget) -> Result<Option<Vec<u8>>> {
    Ok(
      self
        .handle_row_of_node(node, budget)
        .await?
        .map(|(_, raw)| raw),
    )
  }

  /// Reads the handle space and bytes mapped to one node.
  async fn handle_row_of_node(
    &self,
    node: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<(HandleSpace, Vec<u8>)>> {
    let ts = self.backend.tso().await?;
    self.handle_row_of_node_at(node, ts, budget).await
  }

  /// Reads the handle space and bytes mapped to one node at a fixed snapshot.
  async fn handle_row_of_node_at(
    &self,
    node: u64,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<(HandleSpace, Vec<u8>)>> {
    let Some(raw) = self.get_row_at(&self.handle_key(node), ts, budget).await? else {
      return Ok(None);
    };
    let (&code, rest) = raw
      .split_first()
      .ok_or(Error::CorruptEntry("hnsw handle mapping space"))?;
    let space =
      HandleSpace::from_code(code).ok_or(Error::CorruptEntry("hnsw handle mapping space"))?;
    Ok(Some((space, rest.to_vec())))
  }

  /// Reads the node mapped to one handle.
  pub async fn node_of_handle(
    &self,
    handle: &Handle,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    let ts = self.backend.tso().await?;
    self.node_of_handle_at(handle, ts, budget).await
  }

  /// Reads the node mapped to one handle at an explicit snapshot timestamp.
  pub async fn node_of_handle_at(
    &self,
    handle: &Handle,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    let Some(raw) = self
      .get_row_at(&self.reverse_key(handle), ts, budget)
      .await?
    else {
      return Ok(None);
    };
    let node = raw
      .as_slice()
      .try_into()
      .map(u64::from_be_bytes)
      .map_err(|_| Error::CorruptEntry("hnsw reverse mapping width"))?;
    Ok(Some(node))
  }

  /// Distance metric.
  #[inline]
  pub const fn metric(&self) -> VectorMetric {
    self.metric
  }

  /// Number of nodes this handle committed to the queue and has not observed
  /// drained yet.
  ///
  /// The queue itself is authoritative in TiKV. Transaction-local enqueues are
  /// never published before the caller commits, and every successful flush
  /// reconciles the view with the persisted prefix, so a rollback or another
  /// writer's merge can never leave a permanent phantom entry.
  #[inline]
  pub fn delta_len(&self) -> usize {
    self.pending.len()
  }

  /// Read-only snapshot of the configuration row and mutable state.
  ///
  /// The configuration is `None` until the first writer establishes it.
  async fn load_meta(&self, ctx: ReadCtx<'_>) -> Result<(Option<HnswConfig>, HnswState)> {
    let config_key = self.meta_key();
    let state_key = self.state_key();
    let key_li = vec![config_key, state_key];
    let value_li = self
      .backend
      .get(GetReq {
        key_li: key_li.clone(),
        ts: ctx.ts,
        mode: ReadMode::Leader,
        budget: ctx.budget,
        now: Instant::now(),
        request_source: Some(LocalHipStr::from(REQUEST_SOURCE)),
      })
      .await?;
    self.observe_get(&key_li, &value_li);
    let mut value_li = value_li.into_iter();
    let config = match value_li.next().flatten() {
      Some(raw) => Some(HnswConfig::decode(&raw)?),
      None => None,
    };
    if let Some(config) = config {
      if config.dim != 0 && config.metric != self.metric {
        return Err(Error::InvalidSpec(
          "persisted hnsw metric differs from this index",
        ));
      }
      self.config.set(Some(config));
    }
    let state = match value_li.next().flatten() {
      Some(raw) => HnswState::decode(&raw)?,
      None => HnswState::default(),
    };
    if state.graph_epoch != self.epoch.get() {
      self.upper.clear();
      self.vector_cache.clear();
      self.epoch.set(state.graph_epoch);
    }
    Ok((config, state))
  }

  /// Loads the adjacency rows of one node at every requested level in a
  /// single batched read.
  ///
  /// The overlay and warm cache are consulted first, so a merge still observes
  /// its own in-batch writes and a search reuses cached rows.
  async fn adjacency_li_at(
    &self,
    node: u64,
    level_li: &[u8],
    ctx: ReadCtx<'_>,
  ) -> Result<HashMap<u8, Rc<[u64]>>> {
    let mut out: HashMap<u8, Rc<[u64]>> = HashMap::with_capacity(level_li.len());
    let mut key_li = Vec::with_capacity(level_li.len());
    let mut key_level_li = Vec::with_capacity(level_li.len());
    for &level in level_li {
      if let Some(row) = ctx.overlay.and_then(|map| map.get(&(level, node))) {
        out.insert(level, Rc::from(row.neighbor_li.as_slice()));
        continue;
      }
      if !ctx.refresh
        && let Some(cached) = self.upper.get(level, node)
      {
        out.insert(level, cached);
        continue;
      }
      key_li.push(self.adjacency_key(level, node));
      key_level_li.push(level);
    }
    if key_li.is_empty() {
      return Ok(out);
    }
    let observe_key_li = key_li.clone();
    let value_li = self
      .backend
      .get(GetReq {
        key_li,
        ts: ctx.ts,
        mode: ReadMode::Leader,
        budget: ctx.budget,
        now: Instant::now(),
        request_source: Some(LocalHipStr::from(REQUEST_SOURCE)),
      })
      .await?;
    self.observe_get(&observe_key_li, &value_li);
    for (level, raw) in key_level_li.into_iter().zip(value_li) {
      let Some(raw) = raw else {
        continue;
      };
      let neighbor_li: Rc<[u64]> = Rc::from(decode_adjacency(&raw)?);
      if !ctx.refresh {
        self.upper.insert(level, node, Rc::clone(&neighbor_li));
      }
      out.insert(level, neighbor_li);
    }
    Ok(out)
  }

  /// Loads vector, adjacency and tombstone state for `id_li` at one level.
  ///
  /// The overlay carries adjacency rows already rewritten by the current merge
  /// batch, so a later read sees the in-batch value instead of the snapshot.
  ///
  /// Tombstones are always validated against the current read snapshot, even
  /// when the vector or adjacency came from a warm cache: another writer may
  /// have deleted the node after the cached row was produced. Dead nodes are
  /// evicted from both caches immediately; the returned entry keeps only its
  /// tombstone marker and graph rows so callers can route around it while
  /// cleaning up, but every result selection skips it.
  async fn load_node_li(
    &self,
    layer: usize,
    id_li: &[u64],
    ctx: ReadCtx<'_>,
  ) -> Result<HashMap<u64, NodeData>> {
    let level = u8::try_from(layer).map_err(|_| Error::IdOverflow)?;
    let mut out: HashMap<u64, NodeData> = HashMap::with_capacity(id_li.len());
    let mut key_li = Vec::with_capacity(id_li.len() * 3);
    let mut key_meta_li: Vec<(u64, KeyKind)> = Vec::with_capacity(id_li.len() * 3);
    for &id in id_li {
      if out.contains_key(&id) {
        continue;
      }
      out.insert(id, NodeData::default());
      let vector = if ctx.refresh {
        None
      } else {
        self.vector_cache.get(&id)
      };
      if let Some(vector) = vector {
        if let Some(slot) = out.get_mut(&id) {
          slot.vector = Some(vector);
        }
      } else {
        key_li.push(self.vector_key(id));
        key_meta_li.push((id, KeyKind::Vector));
      }
      let adjacency = ctx
        .overlay
        .and_then(|map| map.get(&(level, id)))
        .map(|row| Rc::from(row.neighbor_li.as_slice()))
        .or_else(|| {
          if ctx.refresh {
            None
          } else {
            self.upper.get(level, id)
          }
        });
      if let Some(adjacency) = adjacency {
        if let Some(slot) = out.get_mut(&id) {
          slot.neighbor_li = Some(adjacency);
        }
      } else {
        key_li.push(self.adjacency_key(level, id));
        key_meta_li.push((id, KeyKind::Adjacency));
      }
      // Unlike vector and adjacency rows, a tombstone is never cached: it is
      // fetched for every node so an in-flight deletion can never hide behind
      // a warm cache.
      key_li.push(self.tombstone_key(id));
      key_meta_li.push((id, KeyKind::Tombstone));
    }
    if key_li.is_empty() {
      return Ok(out);
    }
    let observe_key_li = key_li.clone();
    let value_li = self
      .backend
      .get(GetReq {
        key_li,
        ts: ctx.ts,
        mode: ReadMode::Leader,
        budget: ctx.budget,
        now: Instant::now(),
        request_source: Some(LocalHipStr::from(REQUEST_SOURCE)),
      })
      .await?;
    self.observe_get(&observe_key_li, &value_li);
    for ((id, kind), raw) in key_meta_li.into_iter().zip(value_li) {
      let Some(slot) = out.get_mut(&id) else {
        continue;
      };
      match kind {
        KeyKind::Vector => {
          if let Some(raw) = raw {
            let rc: Rc<[f32]> = Rc::from(decode_vector(&raw)?);
            slot.vector = Some(Rc::clone(&rc));
            // A merge reads at its own snapshot and must not publish snapshot
            // state into the warm caches that later searches reuse.
            if !ctx.refresh {
              self.vector_cache.insert(id, rc);
            }
          }
        }
        KeyKind::Adjacency => {
          if let Some(raw) = raw {
            let neighbor_li: Rc<[u64]> = Rc::from(decode_adjacency(&raw)?);
            slot.neighbor_li = Some(Rc::clone(&neighbor_li));
            if !ctx.refresh {
              self.upper.insert(level, id, neighbor_li);
            }
          }
        }
        KeyKind::Tombstone => slot.tombstone = raw.is_some(),
      }
    }
    let max_level = self
      .config
      .get()
      .map_or(DEFAULT_HNSW_MAX_LEVEL, |config| config.max_level);
    for (&id, data) in &out {
      if !data.tombstone {
        continue;
      }
      self.vector_cache.remove(&id);
      self.upper.remove_node(id, max_level);
    }
    Ok(out)
  }

  /// Scans one prefix at the request snapshot, collecting at most `limit`.
  async fn scan_prefix(
    &self,
    prefix: &[u8],
    limit: u32,
    ctx: ReadCtx<'_>,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let end = strinc(prefix).unwrap_or_default();
    let mut out = Vec::new();
    let mut cursor = prefix.to_vec();
    let page = limit.clamp(1, SCAN_PAGE);
    loop {
      let pair_li = self
        .scan_page(cursor.clone(), end.clone(), page, ctx)
        .await?;
      self.observe_pairs(&pair_li);
      let exhausted = pair_li.len() < page as usize;
      let last = pair_li.last().map(|(key, _)| key.clone());
      out.extend(pair_li);
      if exhausted || out.len() >= limit as usize {
        break;
      }
      let Some(last) = last else {
        break;
      };
      let next = next_key(&last);
      if next <= cursor {
        break;
      }
      cursor = next;
    }
    out.truncate(limit as usize);
    Ok(out)
  }

  /// Scans one page of `[begin, end)` at the request snapshot.
  async fn scan_page(
    &self,
    begin: Vec<u8>,
    end: Vec<u8>,
    limit: u32,
    ctx: ReadCtx<'_>,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    Ok(
      self
        .backend
        .scan(ScanReq {
          begin,
          end,
          limit,
          ts: ctx.ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: false,
          request_source: LocalHipStr::from(REQUEST_SOURCE),
          budget: ctx.budget,
          now: Instant::now(),
        })
        .await?,
    )
  }

  /// Commits mutations read at the request snapshot.
  async fn commit_at(
    &self,
    mutation_li: Vec<MutationEntry>,
    primary: &[u8],
    ctx: ReadCtx<'_>,
  ) -> Result<()> {
    let usage_delta = self
      .commit_usage_delta(&mutation_li, ctx.ts, ctx.budget)
      .await?;
    let commit_ts = commit_mutation_li_at(
      &self.backend,
      ctx.ts,
      mutation_li,
      primary,
      ctx.budget,
      REQUEST_SOURCE,
    )
    .await?;
    self.record_committed_usage(usage_delta, commit_ts);
    Ok(())
  }

  /// Commits mutations with a freshly allocated start timestamp.
  async fn commit_fresh(
    &self,
    mutation_li: Vec<MutationEntry>,
    primary: &[u8],
    budget: TimeoutBudget,
  ) -> Result<()> {
    let start_ts = self.backend.tso().await?;
    self
      .commit_at(mutation_li, primary, ReadCtx::read(start_ts, budget))
      .await
  }

  /// Immutable configuration with the given vector dimension.
  fn config_of(&self, dim: usize) -> HnswConfig {
    HnswConfig::new(
      self.metric,
      self.m,
      self.ef_construction,
      DEFAULT_HNSW_MAX_LEVEL,
      dim,
    )
  }
}

/// Kind of one graph row in a batched read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyKind {
  Vector,
  Adjacency,
  Tombstone,
}
