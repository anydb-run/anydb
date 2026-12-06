//! Stateless, TiKV-backed HNSW index.
//!
//! The authoritative graph metadata, vectors, adjacency rows, tombstones and
//! the pending-merge queue all live under the index prefix in TiKV. Every node
//! can therefore serve a search or a merge without sharing memory with any
//! other node. The two [`BoundedLru`] caches are read-through only: a miss
//! reloads from TiKV at the same `snapshot_ts`, so an evicted vector can never
//! disappear from a result set.

use core::cmp::Reverse;
use std::{
  collections::{BinaryHeap, VecDeque},
  rc::Rc,
  time::Instant,
};

use anydb_base::{TimeoutBudget, strinc};
use anydb_catalog::{BoundedLru, commit_mutation_li, commit_mutation_li_at};
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode, ScanReq, TiKvTxn};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  error::{Error, Result},
  hnsw::{
    codec::{
      HnswMeta, KvHnsw, MARKER_VALUE, decode_adjacency, decode_vector, encode_adjacency,
      encode_vector,
    },
    graph::Hnsw,
    metric::{Candidate, VectorMetric, ord_distance, validate_vector},
  },
};

/// Default graph degree when the index has no persisted metadata yet.
pub const DEFAULT_HNSW_M: usize = 16;
/// Default construction beam when the index has no persisted metadata yet.
pub const DEFAULT_HNSW_EF_CONSTRUCTION: usize = 64;
/// Default maximum level when the index has no persisted metadata yet.
pub const DEFAULT_HNSW_MAX_LEVEL: usize = 12;
/// Page size of the full-scan fallback.
const SCAN_PAGE: u32 = 1_024;
/// Metrics label of internal vector search reads.
const REQUEST_SOURCE: &str = "internal_hnsw";

/// Pending online graph merges kept in one process.
///
/// The authoritative queue is persisted under the index prefix; this helper
/// only deduplicates the nodes a caller batches before writing them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeltaQueue {
  spec: KvHnsw,
  pending_li: VecDeque<u64>,
  pending_set: HashSet<u64>,
}

impl DeltaQueue {
  /// Creates an empty queue for one vector index.
  #[inline]
  pub fn new(spec: KvHnsw) -> Self {
    Self {
      spec,
      pending_li: VecDeque::new(),
      pending_set: HashSet::new(),
    }
  }

  /// Borrows the index location.
  #[inline]
  pub fn spec(&self) -> &KvHnsw {
    &self.spec
  }

  /// Appends one node to merge, ignoring a duplicate.
  #[inline]
  pub fn enqueue(&mut self, node: u64) {
    if self.pending_set.insert(node) {
      self.pending_li.push_back(node);
    }
  }

  /// Removes and returns up to `limit` pending nodes.
  pub fn take_batch(&mut self, limit: usize) -> Vec<u64> {
    let take = limit.min(self.pending_li.len());
    let mut out = Vec::with_capacity(take);
    for _ in 0..take {
      if let Some(node) = self.pending_li.pop_front() {
        self.pending_set.remove(&node);
        out.push(node);
      }
    }
    out
  }

  /// Number of pending nodes.
  #[inline]
  pub fn len(&self) -> usize {
    self.pending_li.len()
  }

  /// Whether the queue is empty.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.pending_li.is_empty()
  }
}

/// One cached adjacency row.
type NeighborRc = Rc<[u64]>;

/// Adjacency cache keyed by `(level, node)`.
type UpperRow = BoundedLru<(u8, u64), NeighborRc>;

/// Read-through cache of adjacency rows keyed by `(level, node)`.
pub struct UpperLayerCache {
  entry: UpperRow,
}

impl UpperLayerCache {
  /// Creates a cache with the given node capacity.
  pub fn new(cap: usize) -> Result<Self> {
    Ok(Self {
      entry: BoundedLru::new(cap)?,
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
  pub fn remove_node(&self, node: u64, top_level: u8) {
    for level in 0..=top_level {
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
  delta_n: usize,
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
    Ok(Self {
      backend,
      spec,
      metric,
      upper: UpperLayerCache::new(cache_cap)?,
      vector_cache: BoundedLru::new(cache_cap)?,
      delta_n: 0,
    })
  }

  /// Index location.
  #[inline]
  pub const fn spec(&self) -> &KvHnsw {
    &self.spec
  }

  /// Distance metric.
  #[inline]
  pub const fn metric(&self) -> VectorMetric {
    self.metric
  }

  /// Number of nodes this process queued for merge.
  #[inline]
  pub const fn delta_len(&self) -> usize {
    self.delta_n
  }

  /// Queues one node for the persisted background merge.
  ///
  /// The delta row is committed through the shared catalog commit kernel, so
  /// the queue survives node restarts and is visible to every node.
  pub async fn enqueue(&mut self, node: u64, budget: TimeoutBudget) -> Result<()> {
    let key = self.spec.delta_key(node)?;
    self
      .commit_li(vec![MutationEntry::put(&key, &MARKER_VALUE)], &key, budget)
      .await?;
    self.delta_n = self.delta_n.saturating_add(1);
    Ok(())
  }

  /// Queues one node inside a caller-owned transaction.
  pub fn enqueue_in_txn<C: KvClient + Clone + 'static>(
    &mut self,
    txn: &mut TiKvTxn<C>,
    node: u64,
  ) -> Result<()> {
    txn.put(&self.spec.delta_key(node)?, &MARKER_VALUE)?;
    self.delta_n = self.delta_n.saturating_add(1);
    Ok(())
  }

  /// Persists one vector and its level-0 adjacency, then caches both.
  pub async fn put_node(
    &mut self,
    node: u64,
    vector: &[f32],
    neighbor_li: &[u64],
    budget: TimeoutBudget,
  ) -> Result<()> {
    self.put_node_at(node, vector, neighbor_li, budget).await
  }

  /// Persists one vector and its level-0 adjacency under `budget`.
  pub async fn put_node_at(
    &mut self,
    node: u64,
    vector: &[f32],
    neighbor_li: &[u64],
    budget: TimeoutBudget,
  ) -> Result<()> {
    validate_vector(vector)?;
    let vector_key = self.spec.vector_key(node)?;
    let adjacency_key = self.spec.adjacency_key(0, node)?;
    let meta_key = self.spec.meta_key()?;
    let start_ts = self.backend.tso().await?;
    let existing = self
      .backend
      .get(GetReq {
        key_li: vec![meta_key.clone(), vector_key.clone()],
        ts: start_ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    let mut meta = match existing.first().and_then(|raw| raw.as_deref()) {
      Some(raw) => HnswMeta::decode(raw)?,
      None => HnswMeta::empty(
        self.metric,
        DEFAULT_HNSW_M,
        DEFAULT_HNSW_EF_CONSTRUCTION,
        DEFAULT_HNSW_MAX_LEVEL,
      ),
    };
    let is_new = matches!(existing.get(1), None | Some(None));
    if meta.dim == 0 {
      meta.dim = vector.len();
    }
    if meta.dim != vector.len() {
      return Err(Error::InvalidVector);
    }
    if meta.entry.is_none() {
      meta.entry = Some(node);
    }
    if is_new {
      meta.node_cnt = meta.node_cnt.saturating_add(1);
    }
    let mutations = vec![
      MutationEntry::put(&vector_key, &encode_vector(vector)?),
      MutationEntry::put(&adjacency_key, &encode_adjacency(neighbor_li)),
      MutationEntry::put(&meta_key, &meta.encode()),
    ];
    commit_mutation_li_at(
      &self.backend,
      start_ts,
      mutations,
      &meta_key,
      budget,
      crate::INDEX_SOURCE,
    )
    .await?;
    self.vector_cache.insert(node, Rc::from(vector));
    self.upper.insert(0, node, Rc::from(neighbor_li.to_vec()));
    Ok(())
  }

  /// Persists one vector and its level-0 adjacency inside a caller transaction.
  pub async fn put_node_in_txn<C: KvClient + Clone + 'static>(
    &mut self,
    txn: &mut TiKvTxn<C>,
    node: u64,
    vector: &[f32],
    neighbor_li: &[u64],
    _budget: TimeoutBudget,
  ) -> Result<()> {
    validate_vector(vector)?;
    let vector_key = self.spec.vector_key(node)?;
    let adjacency_key = self.spec.adjacency_key(0, node)?;
    let meta_key = self.spec.meta_key()?;
    let mut meta = match txn.get(&meta_key).await? {
      Some(raw) => HnswMeta::decode(&raw)?,
      None => HnswMeta::empty(
        self.metric,
        DEFAULT_HNSW_M,
        DEFAULT_HNSW_EF_CONSTRUCTION,
        DEFAULT_HNSW_MAX_LEVEL,
      ),
    };
    if meta.dim == 0 {
      meta.dim = vector.len();
    }
    if meta.dim != vector.len() {
      return Err(Error::InvalidVector);
    }
    if meta.entry.is_none() {
      meta.entry = Some(node);
    }
    if txn.get(&vector_key).await?.is_none() {
      meta.node_cnt = meta.node_cnt.saturating_add(1);
    }
    txn.put(&vector_key, &encode_vector(vector)?)?;
    txn.put(&adjacency_key, &encode_adjacency(neighbor_li))?;
    txn.put(&meta_key, &meta.encode())?;
    Ok(())
  }

  /// Persists a tombstone for one node.
  pub async fn mark_tombstone(&mut self, node: u64, budget: TimeoutBudget) -> Result<()> {
    self.mark_tombstone_at(node, budget).await
  }

  /// Persists a tombstone under `budget`.
  pub async fn mark_tombstone_at(&mut self, node: u64, budget: TimeoutBudget) -> Result<()> {
    let key = self.spec.tombstone_key(node)?;
    self
      .commit_li(vec![MutationEntry::put(&key, &MARKER_VALUE)], &key, budget)
      .await?;
    self.vector_cache.remove(&node);
    self.upper.remove_node(node, u8::MAX);
    Ok(())
  }

  /// Persists a tombstone inside a caller transaction.
  pub fn mark_tombstone_in_txn<C: KvClient + Clone + 'static>(
    &mut self,
    txn: &mut TiKvTxn<C>,
    node: u64,
  ) -> Result<()> {
    txn.put(&self.spec.tombstone_key(node)?, &MARKER_VALUE)?;
    self.vector_cache.remove(&node);
    self.upper.remove_node(node, u8::MAX);
    Ok(())
  }

  /// Drains up to `limit` queued nodes and merges them into the TiKV graph.
  ///
  /// The whole merge reads at one snapshot timestamp and commits adjacency,
  /// metadata and queue deletions in one transaction, so a crash never leaves
  /// a half-linked level.
  pub async fn flush_delta(&mut self, limit: usize, budget: TimeoutBudget) -> Result<usize> {
    let start_ts = self.backend.tso().await?;
    let delta_prefix = self.spec.delta_prefix()?;
    let delta_raw_li = self
      .scan_prefix(&delta_prefix, start_ts, budget, limit as u32)
      .await?;
    let mut pending_li = Vec::with_capacity(delta_raw_li.len());
    for (key, _) in &delta_raw_li {
      let node = KvHnsw::node_of(&delta_prefix, key)?;
      if !pending_li.contains(&node) {
        pending_li.push(node);
      }
    }
    if pending_li.is_empty() {
      return Ok(0);
    }
    let meta = self.load_meta(start_ts, budget).await?;
    let mut vector_li = self.scan_vector_li(start_ts, budget).await?;
    let tombstone = self.scan_tombstone_li(start_ts, budget).await?;
    let adjacency = self.scan_adjacency_li(start_ts, budget).await?;
    let pending_set: HashSet<u64> = pending_li.iter().copied().collect();
    let mut graph = Hnsw::new(meta.metric, meta.m, meta.ef_construction, meta.max_level);
    for (node, vector) in &vector_li {
      if pending_set.contains(node) || tombstone.contains(node) {
        continue;
      }
      let level = adjacency
        .iter()
        .filter_map(|((level, owner), _)| (*owner == *node).then_some(*level))
        .max()
        .map_or(0, usize::from);
      let neighbor_li = adjacency
        .iter()
        .filter_map(|((level, owner), list)| (*owner == *node).then_some((*level, list.clone())))
        .collect();
      graph.hydrate_node(*node, vector.clone(), level, neighbor_li)?;
    }
    graph.set_entry(meta.entry, meta.top_level);
    graph.ensure_entry();
    for node in &pending_li {
      if tombstone.contains(node) {
        continue;
      }
      let Some(vector) = vector_li.remove(node) else {
        continue;
      };
      graph.insert(*node, vector)?;
    }

    let mut mutations = Vec::new();
    for (level, map) in graph.level_li().iter().enumerate() {
      let level = u8::try_from(level).map_err(|_| Error::IdOverflow)?;
      for (node, neighbor_li) in map {
        // Empty rows still record that the node occupies this level, which the
        // next merge needs to rebuild the level assignment.
        mutations.push(MutationEntry::put(
          &self.spec.adjacency_key(level, *node)?,
          &encode_adjacency(neighbor_li),
        ));
      }
    }
    for (level, owner) in adjacency.keys() {
      if tombstone.contains(owner) {
        mutations.push(MutationEntry::delete(
          &self.spec.adjacency_key(*level, *owner)?,
        ));
      }
    }
    let (entry, top_level) = graph
      .best_entry()
      .map_or((None, 0), |(id, level)| (Some(id), level));
    let next_meta = HnswMeta {
      metric: meta.metric,
      m: meta.m,
      ef_construction: meta.ef_construction,
      max_level: meta.max_level,
      dim: graph.dim(),
      entry,
      top_level,
      node_cnt: u64::try_from(graph.vector_li().len()).unwrap_or(u64::MAX),
    };
    let meta_key = self.spec.meta_key()?;
    mutations.push(MutationEntry::put(&meta_key, &next_meta.encode()));
    for (key, _) in &delta_raw_li {
      mutations.push(MutationEntry::delete(key));
    }
    commit_mutation_li_at(
      &self.backend,
      start_ts,
      mutations,
      &meta_key,
      budget,
      crate::INDEX_SOURCE,
    )
    .await?;

    for node in &pending_li {
      if let Some(vector) = graph.vector_li().get(node) {
        self.vector_cache.insert(*node, Rc::from(vector.as_slice()));
      }
    }
    // The merge rewrote adjacency rows; drop every cached copy so the next
    // search reloads from TiKV at its own snapshot.
    self.upper.clear();
    self.delta_n = self.delta_n.saturating_sub(pending_li.len());
    Ok(pending_li.len())
  }

  /// Searches at a fresh snapshot timestamp.
  pub async fn search(
    &self,
    query: &[f32],
    k: usize,
    ef_search: usize,
    budget: TimeoutBudget,
  ) -> Result<Vec<(u64, f64)>> {
    let snapshot_ts = self.backend.tso().await?;
    self
      .search_at(query, k, ef_search, snapshot_ts, budget)
      .await
  }

  /// Searches at `snapshot_ts`, loading every missing row from TiKV at that
  /// same snapshot.
  pub async fn search_at(
    &self,
    query: &[f32],
    k: usize,
    ef_search: usize,
    snapshot_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<(u64, f64)>> {
    validate_vector(query)?;
    if k == 0 {
      return Ok(Vec::new());
    }
    let meta = self.load_meta(snapshot_ts, budget).await?;
    if meta.dim == 0 {
      return Ok(Vec::new());
    }
    if query.len() != meta.dim {
      return Err(Error::InvalidVector);
    }
    let ef = ef_search.max(k);
    let mut out = Vec::new();
    if let Some(entry) = meta.entry {
      let mut cur = entry;
      let mut layer = meta.top_level;
      while layer > 0 {
        cur = self
          .greedy_at(query, cur, layer, snapshot_ts, budget)
          .await?;
        layer -= 1;
      }
      out = self
        .search_layer_at(query, cur, ef, snapshot_ts, budget)
        .await?;
    }
    // A partially merged graph may yield fewer live neighbours than the
    // caller asked for; the full vector range is the authority of last resort.
    if out.len() < k {
      let fallback = self.fallback_at(query, k, snapshot_ts, budget).await?;
      let mut seen: HashSet<u64> = out.iter().map(|(id, _)| *id).collect();
      for (id, dist) in fallback {
        if seen.insert(id) {
          out.push((id, dist));
        }
      }
    }
    out.sort_by(|left, right| ord_distance(left.1).total_cmp(&ord_distance(right.1)));
    out.truncate(k);
    Ok(out)
  }

  /// Reads the persisted graph metadata.
  async fn load_meta(&self, ts: u64, budget: TimeoutBudget) -> Result<HnswMeta> {
    let key = self.spec.meta_key()?;
    let value_li = self
      .backend
      .get(GetReq {
        key_li: vec![key],
        ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    match value_li.into_iter().next().flatten() {
      Some(raw) => HnswMeta::decode(&raw),
      None => Ok(HnswMeta::empty(
        self.metric,
        DEFAULT_HNSW_M,
        DEFAULT_HNSW_EF_CONSTRUCTION,
        DEFAULT_HNSW_MAX_LEVEL,
      )),
    }
  }

  /// Greedy descent to the closest neighbor at one level.
  async fn greedy_at(
    &self,
    query: &[f32],
    start: u64,
    layer: usize,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let mut current = start;
    let Some(start_data) = self
      .load_node_li(ts, budget, layer, &[start])
      .await?
      .remove(&start)
    else {
      return Ok(start);
    };
    let Some(start_vector) = start_data.vector else {
      return Ok(start);
    };
    let mut current_dist = self.metric.distance(query, &start_vector);
    loop {
      let neighbor_li: Rc<[u64]> = match self
        .load_node_li(ts, budget, layer, &[current])
        .await?
        .get(&current)
      {
        Some(data) => data
          .neighbor_li
          .clone()
          .unwrap_or_else(|| Rc::from(Vec::new())),
        None => Rc::from(Vec::new()),
      };
      if neighbor_li.is_empty() {
        return Ok(current);
      }
      let data_li = self.load_node_li(ts, budget, layer, &neighbor_li).await?;
      let mut best = current;
      let mut best_dist = current_dist;
      for neighbor in neighbor_li.iter() {
        let Some(data) = data_li.get(neighbor) else {
          continue;
        };
        if data.tombstone {
          continue;
        }
        let Some(vector) = &data.vector else {
          continue;
        };
        let dist = self.metric.distance(query, vector);
        if ord_distance(dist) < ord_distance(best_dist) {
          best = *neighbor;
          best_dist = dist;
        }
      }
      if best == current {
        return Ok(current);
      }
      current = best;
      current_dist = best_dist;
    }
  }

  /// Beam search at layer zero.
  async fn search_layer_at(
    &self,
    query: &[f32],
    entry: u64,
    ef: usize,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<(u64, f64)>> {
    let mut visited = HashSet::new();
    let mut candidate_heap: BinaryHeap<Reverse<Candidate>> = BinaryHeap::new();
    let mut best_heap: BinaryHeap<Candidate> = BinaryHeap::new();
    let entry_data = self.load_node_li(ts, budget, 0, &[entry]).await?;
    if let Some(data) = entry_data.get(&entry)
      && let Some(vector) = &data.vector
    {
      let dist = self.metric.distance(query, vector);
      visited.insert(entry);
      candidate_heap.push(Reverse(Candidate { dist, id: entry }));
      if !data.tombstone {
        best_heap.push(Candidate { dist, id: entry });
      }
    }
    while let Some(Reverse(current)) = candidate_heap.pop() {
      let worst = best_heap
        .peek()
        .map_or(f64::INFINITY, |item| ord_distance(item.dist));
      if best_heap.len() >= ef && ord_distance(current.dist) > worst {
        break;
      }
      let current_data = self.load_node_li(ts, budget, 0, &[current.id]).await?;
      let Some(data) = current_data.get(&current.id) else {
        continue;
      };
      let Some(neighbor_li) = data.neighbor_li.clone() else {
        continue;
      };
      let frontier: Vec<u64> = neighbor_li
        .iter()
        .copied()
        .filter(|neighbor| !visited.contains(neighbor))
        .collect();
      if frontier.is_empty() {
        continue;
      }
      for neighbor in &frontier {
        visited.insert(*neighbor);
      }
      let data_li = self.load_node_li(ts, budget, 0, &frontier).await?;
      for neighbor in frontier {
        let Some(data) = data_li.get(&neighbor) else {
          continue;
        };
        let Some(vector) = &data.vector else {
          continue;
        };
        let dist = self.metric.distance(query, vector);
        let worst = best_heap
          .peek()
          .map_or(f64::INFINITY, |item| ord_distance(item.dist));
        if best_heap.len() < ef || ord_distance(dist) <= worst {
          candidate_heap.push(Reverse(Candidate { dist, id: neighbor }));
        }
        if !data.tombstone && (best_heap.len() < ef || ord_distance(dist) < worst) {
          best_heap.push(Candidate { dist, id: neighbor });
          if best_heap.len() > ef {
            best_heap.pop();
          }
        }
      }
    }
    let mut out: Vec<(u64, f64)> = best_heap
      .into_iter()
      .map(|candidate| (candidate.id, candidate.dist))
      .collect();
    out.sort_by(|left, right| ord_distance(left.1).total_cmp(&ord_distance(right.1)));
    Ok(out)
  }

  /// Scans every live vector and returns the `k` closest.
  async fn fallback_at(
    &self,
    query: &[f32],
    k: usize,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<(u64, f64)>> {
    let vector_prefix = self.spec.vector_prefix()?;
    let vector_raw_li = self
      .scan_prefix(&vector_prefix, ts, budget, u32::MAX)
      .await?;
    let tombstone = self.scan_tombstone_li(ts, budget).await?;
    let mut out: Vec<(u64, f64)> = Vec::with_capacity(vector_raw_li.len());
    for (key, raw) in vector_raw_li {
      let node = KvHnsw::node_of(&vector_prefix, &key)?;
      if tombstone.contains(&node) {
        continue;
      }
      let vector = decode_vector(&raw)?;
      if vector.len() != query.len() {
        continue;
      }
      out.push((node, self.metric.distance(query, &vector)));
      self.vector_cache.insert(node, Rc::from(vector));
    }
    out.sort_by(|left, right| ord_distance(left.1).total_cmp(&ord_distance(right.1)));
    out.truncate(k);
    Ok(out)
  }

  /// Loads vector, adjacency and tombstone state for `id_li`.
  async fn load_node_li(
    &self,
    ts: u64,
    budget: TimeoutBudget,
    level: usize,
    id_li: &[u64],
  ) -> Result<HashMap<u64, NodeData>> {
    let mut out: HashMap<u64, NodeData> = HashMap::with_capacity(id_li.len());
    let mut key_li = Vec::with_capacity(id_li.len() * 3);
    let mut key_meta_li: Vec<(u64, KeyKind)> = Vec::with_capacity(id_li.len() * 3);
    let level = u8::try_from(level).map_err(|_| Error::IdOverflow)?;
    for &id in id_li {
      if out.contains_key(&id) {
        continue;
      }
      out.insert(id, NodeData::default());
      let cached_vector = self.vector_cache.get(&id);
      if cached_vector.is_none() {
        key_li.push(self.spec.vector_key(id)?);
        key_meta_li.push((id, KeyKind::Vector));
      } else if let Some(slot) = out.get_mut(&id) {
        slot.vector = cached_vector;
      }
      let cached_neighbor = self.upper.get(level, id);
      if cached_neighbor.is_none() {
        key_li.push(self.spec.adjacency_key(level, id)?);
        key_meta_li.push((id, KeyKind::Adjacency));
      } else if let Some(slot) = out.get_mut(&id) {
        slot.neighbor_li = cached_neighbor;
      }
      key_li.push(self.spec.tombstone_key(id)?);
      key_meta_li.push((id, KeyKind::Tombstone));
    }
    if key_li.is_empty() {
      return Ok(out);
    }
    let value_li = self
      .backend
      .get(GetReq {
        key_li,
        ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    for ((id, kind), raw) in key_meta_li.into_iter().zip(value_li) {
      let Some(slot) = out.get_mut(&id) else {
        continue;
      };
      match kind {
        KeyKind::Vector => {
          if let Some(raw) = raw {
            let vector = decode_vector(&raw)?;
            let rc: Rc<[f32]> = Rc::from(vector);
            slot.vector = Some(Rc::clone(&rc));
            self.vector_cache.insert(id, rc);
          }
        }
        KeyKind::Adjacency => {
          if let Some(raw) = raw {
            let neighbor_li: Rc<[u64]> = Rc::from(decode_adjacency(&raw)?);
            slot.neighbor_li = Some(Rc::clone(&neighbor_li));
            self.upper.insert(level, id, neighbor_li);
          }
        }
        KeyKind::Tombstone => slot.tombstone = raw.is_some(),
      }
    }
    Ok(out)
  }

  /// Scans one prefix at `ts`.
  async fn scan_prefix(
    &self,
    prefix: &[u8],
    ts: u64,
    budget: TimeoutBudget,
    limit: u32,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let end = strinc(prefix).unwrap_or_default();
    let mut out = Vec::new();
    let mut cursor = prefix.to_vec();
    let page = limit.clamp(1, SCAN_PAGE);
    loop {
      let pair_li = self
        .backend
        .scan(ScanReq {
          begin: cursor.clone(),
          end: end.clone(),
          limit: page,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: false,
          request_source: LocalHipStr::from(REQUEST_SOURCE),
          budget,
          now: Instant::now(),
        })
        .await?;
      let exhausted = pair_li.len() < page as usize;
      let last = pair_li.last().map(|(key, _)| key.clone());
      out.extend(pair_li);
      if exhausted || out.len() >= limit as usize {
        break;
      }
      let Some(mut last) = last else {
        break;
      };
      last.push(0);
      if last <= cursor {
        break;
      }
      cursor = last;
    }
    out.truncate(limit as usize);
    Ok(out)
  }

  /// Scans every stored vector.
  async fn scan_vector_li(&self, ts: u64, budget: TimeoutBudget) -> Result<HashMap<u64, Vec<f32>>> {
    let prefix = self.spec.vector_prefix()?;
    let raw_li = self.scan_prefix(&prefix, ts, budget, u32::MAX).await?;
    let mut out = HashMap::with_capacity(raw_li.len());
    for (key, raw) in raw_li {
      let node = KvHnsw::node_of(&prefix, &key)?;
      out.insert(node, decode_vector(&raw)?);
    }
    Ok(out)
  }

  /// Scans every tombstone.
  async fn scan_tombstone_li(&self, ts: u64, budget: TimeoutBudget) -> Result<HashSet<u64>> {
    let prefix = self.spec.tombstone_prefix()?;
    let raw_li = self.scan_prefix(&prefix, ts, budget, u32::MAX).await?;
    let mut out = HashSet::with_capacity(raw_li.len());
    for (key, _) in raw_li {
      out.insert(KvHnsw::node_of(&prefix, &key)?);
    }
    Ok(out)
  }

  /// Scans every adjacency row keyed by `(level, node)`.
  async fn scan_adjacency_li(
    &self,
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<HashMap<(u8, u64), Vec<u64>>> {
    let prefix = self.spec.adjacency_prefix()?;
    let raw_li = self.scan_prefix(&prefix, ts, budget, u32::MAX).await?;
    let mut out = HashMap::with_capacity(raw_li.len());
    for (key, raw) in raw_li {
      let (level, node) = KvHnsw::adjacency_of(&prefix, &key)?;
      out.insert((level, node), decode_adjacency(&raw)?);
    }
    Ok(out)
  }

  /// Commits a small mutation batch through the shared catalog kernel.
  async fn commit_li(
    &self,
    mutation_li: Vec<MutationEntry>,
    primary: &[u8],
    budget: TimeoutBudget,
  ) -> Result<()> {
    commit_mutation_li(
      &self.backend,
      mutation_li,
      primary,
      budget,
      crate::INDEX_SOURCE,
    )
    .await?;
    Ok(())
  }
}

/// Kind of one graph row in a batched read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyKind {
  Vector,
  Adjacency,
  Tombstone,
}
