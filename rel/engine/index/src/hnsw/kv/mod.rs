//! Stateless, KV-backed HNSW index.
//!
//! The authoritative graph metadata, raw vectors, merged multi-layer adjacency
//! and tombstone rows and the pending-merge queue all live under the index prefix
//! in the KV store. Every node can therefore serve a search or a merge without
//! sharing memory with any other node.

use std::{
  cell::{Cell, RefCell},
  ops::Deref,
  rc::Rc,
};

use anydb_base::{HandleKind, TimeoutBudget};
use anydb_catalog::{CatalogMutation, commit_txn_mutations};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use hlc_clock::HlcTs;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use ordkey::{next_key, prefix_end};

/// One logical key/value row observed by an HNSW scan.
type RowPair = (Vec<u8>, Vec<u8>);

use crate::{
  error::{Error, Result, map_catalog_err},
  hnsw::{
    codec::{
      ADJACENCY_TAG, DELETE_LOG_TAG, DELTA_TAG, HANDLE_TAG, HnswConfig, HnswState, KvHnsw,
      META_TAG, REVERSE_TAG, STATE_TAG, VECTOR_TAG, decode_delete_log, decode_node_layers,
      decode_node_tombstone,
    },
    metric::{CachedVector, VectorMetric, validate_vector_bytes},
  },
  key::Handle,
};

mod cache;
mod ctx;
mod mapping;
mod search;
mod usage;
mod write;

use cache::VectorCache;
use ctx::ReadCtx;
pub use mapping::HandleSpace;
use mapping::{decode_forward, space_of};
pub use write::NodeWrite;

/// Default graph degree when the index has no persisted metadata yet.
pub const DEFAULT_HNSW_M: usize = 16;
/// Default construction beam when the index has no persisted metadata yet.
pub const DEFAULT_HNSW_EF_CONSTRUCTION: usize = 64;
/// Default maximum level when the index has no persisted metadata yet.
pub const DEFAULT_HNSW_MAX_LEVEL: usize = 12;
/// Page size of one streaming scan.
const SCAN_PAGE: u32 = 1_024;

/// One cached adjacency row.
pub(super) type NeighborRc = Rc<[u64]>;

/// In-batch merged adjacency rows keyed by node identifier.
pub(super) type AdjMap = HashMap<u64, NodeAdj>;

/// All layers of one node staged by a merge before it is committed.
#[derive(Debug, Clone, Default)]
pub(super) struct NodeAdj {
  /// Sorted neighbor lists indexed by layer `0..level_cnt`.
  pub(super) layer_li: Vec<Vec<u64>>,
}

/// Observed physical width of every key read by one write attempt.
pub(super) type ObservedBytes = RefCell<HashMap<Vec<u8>, u64>>;

/// Read-only query handle shared by every search on one core.
///
/// Queries never take the writer lock. They share only read-only graph
/// coordinates, the bounded vector cache and the reported usage counters, all
/// of which are updated through short interior-mutability scopes.
pub struct KvHnswQuery<B: KvStore> {
  backend: B,
  spec: KvHnsw,
  metric: VectorMetric,
  vector_cache: VectorCache,
  /// Logical base prefix, `t{phys}_i{index}` unless the owner injected
  /// its own keyspace prefix.
  prefix: Vec<u8>,
  /// Last decoded configuration, so cleanup knows the level ceiling.
  config: Cell<Option<HnswConfig>>,
  /// Last observed vector-overwrite epoch for incremental cache validation.
  epoch: Cell<u64>,
  /// Last observed tombstone-cleanup epoch for targeted cache invalidation.
  delete_epoch: Cell<u64>,
  /// Unreported signed byte delta of committed graph rows.
  usage_delta: Cell<i64>,
  /// Commit timestamp of the newest unreported graph write.
  usage_ts: Cell<u64>,
}

/// One mutable vector index writer over a KV backend.
///
/// The writer shares the read handle with concurrent queries and keeps only
/// insert staging state private, so query I/O never waits on a writer.
pub struct KvHnswIndex<B: KvStore> {
  query: Rc<KvHnswQuery<B>>,
  /// Build degree used when this writer creates the configuration row.
  m: usize,
  /// Build beam used when this writer creates the configuration row.
  ef_construction: usize,
  /// Nodes this handle committed to the queue and has not drained yet.
  pending: HashSet<u64>,
  /// Handle bindings staged for the next vector write.
  pending_bind: mapping::PendingBind,
  /// Observed physical width of every key read by the current write attempt.
  observed_byte: ObservedBytes,
}

impl<B: KvStore> Deref for KvHnswIndex<B> {
  type Target = KvHnswQuery<B>;

  fn deref(&self) -> &Self::Target {
    &self.query
  }
}

/// Graph rows loaded for one node at a requested level.
#[derive(Debug, Clone, Default)]
struct NodeData {
  vector: Option<CachedVector>,
  neighbor_li: Option<Rc<[u64]>>,
  layer_li: Option<Vec<Rc<[u64]>>>,
  tombstone: bool,
}

impl<B: KvStore> KvHnswIndex<B> {
  /// Creates an index over `backend` with the given metric and cache capacity.
  pub fn new(backend: B, spec: KvHnsw, metric: VectorMetric, cache_cap: usize) -> Result<Self> {
    spec.validate()?;
    let prefix = spec.base_prefix()?;
    Ok(Self {
      query: Rc::new(KvHnswQuery {
        backend,
        spec,
        metric,
        vector_cache: VectorCache::with_reclaim(cache_cap)?,
        prefix,
        config: Cell::new(None),
        epoch: Cell::new(0),
        delete_epoch: Cell::new(0),
        usage_delta: Cell::new(0),
        usage_ts: Cell::new(0),
      }),
      m: DEFAULT_HNSW_M,
      ef_construction: DEFAULT_HNSW_EF_CONSTRUCTION,
      pending: HashSet::new(),
      pending_bind: mapping::PendingBind::default(),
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
    let query =
      Rc::get_mut(&mut self.query).ok_or(Error::InvalidSpec("hnsw query handle already shared"))?;
    query.prefix = prefix;
    Ok(self)
  }

  /// Sets the `M` and `ef_construction` parameters used when this writer
  /// creates the immutable configuration row.
  #[must_use]
  pub fn with_hnsw_params(mut self, m: usize, ef_construction: usize) -> Self {
    self.m = m;
    self.ef_construction = ef_construction;
    self
  }

  /// Clones the shareable read-only query handle of this index.
  #[must_use]
  pub fn query_handle(&self) -> Rc<KvHnswQuery<B>> {
    Rc::clone(&self.query)
  }

  /// Number of nodes this handle committed to the queue and has not observed
  /// drained yet.
  #[inline]
  pub fn delta_len(&self) -> usize {
    self.pending.len()
  }

  /// Reads a batch of keys at `ts` and records their physical byte widths.
  async fn batch_get_at(
    &self,
    key_li: &[Vec<u8>],
    ts: Option<HlcTs>,
    budget: TimeoutBudget,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    let value_li = self.query.batch_get_at(key_li, ts, budget).await?;
    self.observe_get(key_li, &value_li);
    Ok(value_li)
  }

  /// Reads one row at an optional snapshot timestamp and records its width.
  async fn get_row_at(
    &self,
    key: &[u8],
    ts: Option<HlcTs>,
    budget: TimeoutBudget,
  ) -> Result<Option<Vec<u8>>> {
    let deadline = budget.effective_deadline_checked()?;
    let val = self.backend.get(key, ts, deadline).await?;
    self.observe_one(key, val.as_deref());
    Ok(val)
  }

  /// Commits mutations on an open transaction and records usage accounting.
  async fn commit_txn_at(
    &self,
    txn: B::Txn,
    mutation_li: Vec<CatalogMutation>,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let usage_delta = self.commit_usage_delta(&mutation_li);
    let commit_ts = commit_txn_mutations(&self.backend, txn, mutation_li, budget)
      .await
      .map_err(map_catalog_err)?;
    self.record_committed_usage(usage_delta, commit_ts);
    Ok(())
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

impl<B: KvStore> KvHnswQuery<B> {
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

  /// Key `prefix || tag`.
  fn tag_key(&self, tag: u8) -> Vec<u8> {
    let mut key = Vec::with_capacity(self.prefix.len() + 1);
    key.extend_from_slice(&self.prefix);
    key.push(tag);
    key
  }

  /// Key `prefix || tag || u64_be(node)` preserving sequential node locality.
  fn node_key(&self, tag: u8, node: u64) -> Vec<u8> {
    let mut key = self.tag_key(tag);
    key.extend_from_slice(&node.to_be_bytes());
    key
  }

  /// Key `prefix || 'a' || u64_be(node)` of the merged multi-layer + tombstone row.
  fn adjacency_key(&self, node: u64) -> Vec<u8> {
    self.node_key(ADJACENCY_TAG, node)
  }

  /// Prefix covering every merged adjacency row of this index.
  fn adjacency_prefix(&self) -> Vec<u8> {
    self.tag_key(ADJACENCY_TAG)
  }

  /// Graph metadata row key.
  fn meta_key(&self) -> Vec<u8> {
    self.tag_key(META_TAG)
  }

  /// Mutable graph state row key.
  fn state_key(&self) -> Vec<u8> {
    self.tag_key(STATE_TAG)
  }

  /// Bounded tombstone-cleanup log row key.
  fn delete_log_key(&self) -> Vec<u8> {
    self.tag_key(DELETE_LOG_TAG)
  }

  /// One stored vector key.
  fn vector_key(&self, node: u64) -> Vec<u8> {
    self.node_key(VECTOR_TAG, node)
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

  /// Reads the handle mapped to one node at a fresh transaction snapshot.
  pub async fn handle_of_node(&self, node: u64, budget: TimeoutBudget) -> Result<Option<Vec<u8>>> {
    let deadline = budget.effective_deadline_checked()?;
    let txn = self.backend.begin(deadline).await?;
    let ts = txn.start_ts();
    let value = self.handle_of_node_at(node, ts, budget).await;
    let rollback = txn.rollback().await;
    let value = value?;
    rollback?;
    Ok(value)
  }

  /// Reads the handle mapped to one node at `ts`.
  pub async fn handle_of_node_at(
    &self,
    node: u64,
    ts: HlcTs,
    budget: TimeoutBudget,
  ) -> Result<Option<Vec<u8>>> {
    Ok(
      self
        .handle_row_of_node_at(node, ts, budget)
        .await?
        .map(|(_, raw)| raw),
    )
  }

  /// Reads the handle space and bytes mapped to one node at `ts`.
  async fn handle_row_of_node_at(
    &self,
    node: u64,
    ts: HlcTs,
    budget: TimeoutBudget,
  ) -> Result<Option<(HandleSpace, Vec<u8>)>> {
    let Some(raw) = self
      .get_row_at(&self.handle_key(node), Some(ts), budget)
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(decode_forward(&raw)?))
  }

  /// Reads the handles mapped to every node in `node_li` at `ts` with one
  /// batched lookup.
  ///
  /// The lookup shares the statement snapshot used by graph traversal, so a
  /// delete or merge committed after the statement started cannot hide a row
  /// that the base-table snapshot still returns.
  pub async fn handles_of_nodes_at(
    &self,
    node_li: &[u64],
    ts: HlcTs,
    budget: TimeoutBudget,
  ) -> Result<Vec<Handle>> {
    if node_li.is_empty() {
      return Ok(Vec::new());
    }
    let key_li: Vec<Vec<u8>> = node_li.iter().map(|&node| self.handle_key(node)).collect();
    let value_li = self.batch_get_at(&key_li, Some(ts), budget).await?;
    let mut out = Vec::with_capacity(node_li.len());
    for raw in value_li {
      let Some(raw) = raw else {
        continue;
      };
      let (space, rest) = decode_forward(&raw)?;
      let kind = match space {
        HandleSpace::Int => HandleKind::IntHandle,
        HandleSpace::Common => HandleKind::CommonHandle,
      };
      out.push(Handle::from_pk_suffix(&rest, kind)?);
    }
    Ok(out)
  }

  /// Reads the node mapped to one handle.
  pub async fn node_of_handle(
    &self,
    handle: &Handle,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    self.node_of_handle_impl(handle, None, budget).await
  }

  /// Reads the node mapped to one handle at an explicit snapshot timestamp.
  pub async fn node_of_handle_at(
    &self,
    handle: &Handle,
    ts: HlcTs,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    self.node_of_handle_impl(handle, Some(ts), budget).await
  }

  /// Reads the node mapped to one handle at an optional snapshot timestamp.
  async fn node_of_handle_impl(
    &self,
    handle: &Handle,
    ts: Option<HlcTs>,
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

  /// Reads a batch of keys at `ts` without write-width observation.
  async fn batch_get_at(
    &self,
    key_li: &[Vec<u8>],
    ts: Option<HlcTs>,
    budget: TimeoutBudget,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    let deadline = budget.effective_deadline_checked()?;
    let key_ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
    Ok(self.backend.batch_get(&key_ref_li, ts, deadline).await?)
  }

  /// Reads a batch inside `ctx` and records widths for an active writer.
  async fn batch_get_ctx(
    &self,
    key_li: &[Vec<u8>],
    ctx: ReadCtx<'_>,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    let value_li = self.batch_get_at(key_li, Some(ctx.ts), ctx.budget).await?;
    if let Some(observed) = ctx.observed {
      usage::observe_get_into(observed, key_li, &value_li);
    }
    Ok(value_li)
  }

  /// Reads one row at `ts` without write-width observation.
  async fn get_row_at(
    &self,
    key: &[u8],
    ts: Option<HlcTs>,
    budget: TimeoutBudget,
  ) -> Result<Option<Vec<u8>>> {
    let deadline = budget.effective_deadline_checked()?;
    Ok(self.backend.get(key, ts, deadline).await?)
  }

  /// Read-only snapshot of the configuration row and mutable state.
  ///
  /// When `!ctx.refresh`, synchronizes the local warm vector cache against
  /// `graph_epoch` and the change frontier in `delete_epoch`, evicting only the
  /// nodes the change log names. Sets `ctx.refresh` when `ctx.ts` reads a
  /// historical snapshot behind this handle's warm epochs, or when a concurrent
  /// writer advanced the graph epoch while the change log was being evicted.
  async fn load_meta(&self, ctx: &mut ReadCtx<'_>) -> Result<(Option<HnswConfig>, HnswState)> {
    let config_key = self.meta_key();
    let state_key = self.state_key();
    let key_li = vec![config_key, state_key];
    let value_li = self.batch_get_ctx(&key_li, *ctx).await?;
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
    if ctx.refresh {
      ctx.cache_epoch = None;
      return Ok((config, state));
    }
    let local_epoch = self.epoch.get();
    let local_del = self.delete_epoch.get();
    if state.graph_epoch < local_epoch || state.delete_epoch < local_del {
      ctx.refresh = true;
      ctx.cache_epoch = None;
      return Ok((config, state));
    }
    if state.graph_epoch > local_epoch {
      self.vector_cache.clear();
      self.epoch.set(state.graph_epoch);
      self.delete_epoch.set(state.delete_epoch);
      ctx.cache_epoch = Some((state.graph_epoch, state.delete_epoch));
      return Ok((config, state));
    }
    if state.delete_epoch > local_del {
      let evict_ctx = *ctx;
      self.evict_changed_since(local_del, evict_ctx).await?;
      if self.epoch.get() != local_epoch || self.delete_epoch.get() != local_del {
        ctx.refresh = true;
        ctx.cache_epoch = None;
        return Ok((config, state));
      }
      if state.delete_epoch > self.delete_epoch.get() {
        self.delete_epoch.set(state.delete_epoch);
      }
    }
    ctx.cache_epoch = Some((local_epoch, self.delete_epoch.get()));
    Ok((config, state))
  }

  /// Evicts only the nodes the change log records after `since_change_epoch`
  /// while leaving unrelated warmed vectors cached.
  async fn evict_changed_since(&self, since_change_epoch: u64, ctx: ReadCtx<'_>) -> Result<()> {
    if self.vector_cache.is_empty() {
      return Ok(());
    }
    let key = self.delete_log_key();
    let raw = self
      .batch_get_ctx(&[key], ctx)
      .await?
      .into_iter()
      .next()
      .flatten();
    let Some(raw) = raw else {
      // The change frontier advanced without a persisted change log, so the
      // invalidated node ids are unknown; surface the corruption instead of
      // silently dropping the whole cache.
      return Err(Error::CorruptEntry("hnsw change log missing"));
    };
    for (change_epoch, node) in decode_delete_log(&raw)? {
      if change_epoch > since_change_epoch {
        self.vector_cache.remove(&node);
      }
    }
    Ok(())
  }

  /// Loads vector and merged adjacency+tombstone state for `id_li` at one level.
  async fn load_node_li(
    &self,
    layer: usize,
    id_li: &[u64],
    ctx: ReadCtx<'_>,
  ) -> Result<HashMap<u64, NodeData>> {
    self.load_nodes_inner(Some(layer), true, id_li, ctx).await
  }

  /// Loads pending-merge nodes without evicting vectors that lack an adjacency row yet.
  async fn load_pending_node_li(
    &self,
    layer: usize,
    id_li: &[u64],
    ctx: ReadCtx<'_>,
  ) -> Result<HashMap<u64, NodeData>> {
    self.load_nodes_inner(Some(layer), false, id_li, ctx).await
  }

  /// Loads vector and tombstone state for `id_li` without decoding neighbor lists.
  async fn load_vector_and_tombstone_li(
    &self,
    id_li: &[u64],
    ctx: ReadCtx<'_>,
  ) -> Result<HashMap<u64, NodeData>> {
    self.load_nodes_inner(None, false, id_li, ctx).await
  }

  async fn load_nodes_inner(
    &self,
    layer: Option<usize>,
    evict_missing_adj: bool,
    id_li: &[u64],
    ctx: ReadCtx<'_>,
  ) -> Result<HashMap<u64, NodeData>> {
    let cache_epoch = self.validated_cache_epoch(ctx);
    let mut out: HashMap<u64, NodeData> = HashMap::with_capacity(id_li.len());
    let mut key_li = Vec::with_capacity(id_li.len() * 2);
    let mut key_meta_li: Vec<(u64, KeyKind)> = Vec::with_capacity(id_li.len() * 2);
    for &id in id_li {
      if out.contains_key(&id) {
        continue;
      }
      let mut slot = NodeData::default();
      let vector = cache_epoch.and_then(|epoch| self.vector_cache.get(&id, epoch));
      if let Some(vector) = vector {
        slot.vector = Some(vector);
      } else {
        key_li.push(self.vector_key(id));
        key_meta_li.push((id, KeyKind::Vector));
      }
      if let Some(adj) = ctx.overlay.and_then(|map| map.get(&id)) {
        let rc_li: Vec<Rc<[u64]>> = adj
          .layer_li
          .iter()
          .map(|list| Rc::from(list.as_slice()))
          .collect();
        if let Some(level) = layer {
          slot.neighbor_li = rc_li.get(level).cloned();
        }
        slot.layer_li = Some(rc_li);
      } else {
        // Single merged row carries tombstone bit and all adjacency layers.
        key_li.push(self.adjacency_key(id));
        key_meta_li.push((id, KeyKind::Adjacency));
      }
      out.insert(id, slot);
    }
    if key_li.is_empty() {
      return Ok(out);
    }
    let value_li = self.batch_get_ctx(&key_li, ctx).await?;
    // Re-check after await so concurrent epoch bumps do not poison warm caches.
    let publish_epoch = self.validated_cache_epoch(ctx);
    for ((id, kind), raw) in key_meta_li.into_iter().zip(value_li) {
      let Some(slot) = out.get_mut(&id) else {
        continue;
      };
      match kind {
        KeyKind::Vector => {
          if let Some(raw) = raw {
            validate_vector_bytes(&raw)?;
            let cached = CachedVector::from_kv_bytes(raw);
            slot.vector = Some(cached.clone());
            if let Some(epoch) = publish_epoch {
              self.vector_cache.insert(id, cached, epoch);
            }
          }
        }
        KeyKind::Adjacency => {
          if let Some(raw) = raw {
            if let Some(level) = layer {
              let decoded = decode_node_layers(&raw)?;
              slot.tombstone = decoded.tombstone;
              let rc_li: Vec<Rc<[u64]>> = decoded.layer_li.into_iter().map(Rc::from).collect();
              slot.neighbor_li = rc_li.get(level).cloned();
              slot.layer_li = Some(rc_li);
            } else {
              slot.tombstone = decode_node_tombstone(&raw)?;
            }
          } else if evict_missing_adj {
            // Graph node missing its merged adjacency row was reclaimed; evict cached vector.
            slot.vector = None;
            if publish_epoch.is_some() {
              self.vector_cache.remove(&id);
            }
          }
        }
      }
    }
    if publish_epoch.is_some() {
      for (&id, data) in &out {
        if !data.tombstone {
          continue;
        }
        self.vector_cache.remove(&id);
      }
    }
    Ok(out)
  }

  /// Validated graph epoch when `ctx` still matches this handle's epochs.
  fn validated_cache_epoch(&self, ctx: ReadCtx<'_>) -> Option<u64> {
    if ctx.refresh {
      return None;
    }
    let (epoch, del_epoch) = ctx.cache_epoch?;
    (self.epoch.get() == epoch && self.delete_epoch.get() == del_epoch).then_some(epoch)
  }

  /// Scans one prefix at the request snapshot, collecting at most `limit`.
  async fn scan_prefix(&self, prefix: &[u8], limit: u32, ctx: ReadCtx<'_>) -> Result<Vec<RowPair>> {
    let end = prefix_end(prefix).ok_or(Error::CorruptEntry("scan prefix has no upper bound"))?;
    let mut out = Vec::new();
    let mut cursor = prefix.to_vec();
    let page = limit.clamp(1, SCAN_PAGE);
    loop {
      let pair_li = self
        .scan_page(cursor.clone(), end.clone(), page, ctx)
        .await?;
      if let Some(observed) = ctx.observed {
        usage::observe_pairs_into(observed, &pair_li);
      }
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
  ) -> Result<Vec<RowPair>> {
    let deadline = ctx.budget.effective_deadline_checked()?;
    let limit_n = usize::try_from(limit).map_err(|_| Error::IdOverflow)?;
    let pair_li = self
      .backend
      .scan(
        &KeyRange::forward(begin, end, limit_n),
        Some(ctx.ts),
        deadline,
      )
      .await?;
    Ok(
      pair_li
        .into_iter()
        .map(|pair| (pair.key, pair.val))
        .collect(),
    )
  }
}

/// Kind of one graph row in a batched read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyKind {
  Vector,
  Adjacency,
}
