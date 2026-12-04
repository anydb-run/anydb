//! Partitioned KV-backed HNSW graph and its in-core upper-layer cache.
//!
//! The graph is stored as one adjacency row per `(level, node)` under
//! `t{phys}_i{index}` plus the Mode A `[0x04, scope]` prefix, so two logical
//! tables sharing a physical template can never read each other's neighbors.
//! Deletes write a tombstone instead of relinking the graph; online inserts go
//! through a delta queue that a background worker merges at low priority.

use core::cmp::{Ordering, Reverse};
use std::{collections::BinaryHeap, time::Instant};

use anydb_base::{KeyRange, ScopeId, TimeoutBudget};
use anydb_catalog::BoundedLru;
use anydb_kv::{
  CommitReq, DEFAULT_LOCK_TTL_MS, GetReq, KvClient, MutationEntry, PrewriteReq, ReadMode,
  RollbackReq,
};
use anydb_tuple::{VectorFloat32, VectorFloat32Ref, encode_index_key, encode_scope_datum};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::error::{Error, Result};

/// Adjacency row marker inside an index prefix.
pub const ADJACENCY_TAG: u8 = b'a';
/// Vector payload marker inside an index prefix.
pub const VECTOR_TAG: u8 = b'v';
/// Tombstone row marker inside an index prefix.
pub const TOMBSTONE_TAG: u8 = b'd';
/// First physical table id available to a user table.
const FIRST_USER_PHYS_TABLE_ID: i64 = 1024;
/// Payload of one tombstone row.
const TOMBSTONE_VALUE: [u8; 1] = [1];

/// Encodes one vector in TiKV `VectorFloat32` wire form.
pub fn encode_vector(value: &[f32]) -> Result<Vec<u8>> {
  let vector = VectorFloat32::from_f32(value).map_err(|_| Error::InvalidVector)?;
  let mut out = Vec::with_capacity(vector.encoded_len());
  vector.encode(&mut out);
  Ok(out)
}

/// Decodes one TiKV `VectorFloat32` wire payload.
pub fn decode_vector(raw: &[u8]) -> Result<Vec<f32>> {
  let mut data = raw;
  let vector = VectorFloat32::decode(&mut data)?;
  let payload = vector.as_ref().as_raw();
  Ok(
    payload
      .as_chunks::<4>()
      .0
      .iter()
      .map(|chunk| f32::from_le_bytes(*chunk))
      .collect(),
  )
}

/// Encodes an adjacency row as a sequence of big-endian node identifiers.
pub fn encode_adjacency(neighbor_li: &[u64]) -> Vec<u8> {
  let mut out = Vec::with_capacity(neighbor_li.len() * 8);
  for neighbor in neighbor_li {
    out.extend_from_slice(&neighbor.to_be_bytes());
  }
  out
}

/// Decodes an adjacency row.
pub fn decode_adjacency(raw: &[u8]) -> Result<Vec<u64>> {
  if !raw.len().is_multiple_of(8) {
    return Err(Error::CorruptEntry("adjacency row width"));
  }
  Ok(
    raw
      .as_chunks::<8>()
      .0
      .iter()
      .map(|chunk| u64::from_be_bytes(*chunk))
      .collect(),
  )
}

/// Distance kernel used by a vector index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VectorMetric {
  /// Squared Euclidean distance.
  L2,
  /// Cosine distance `1 - cos(a, b)`.
  Cosine,
  /// Negative inner product, sorted ascending.
  InnerProduct,
}

impl VectorMetric {
  /// Distance between two vectors.
  pub fn distance(self, left: &[f32], right: &[f32]) -> Result<f64> {
    let left = VectorFloat32Ref::from_f32(left).map_err(|_| Error::InvalidVector)?;
    let right = VectorFloat32Ref::from_f32(right).map_err(|_| Error::InvalidVector)?;
    Ok(match self {
      Self::L2 => left.l2_distance(right)?,
      Self::Cosine => left.cosine_distance(right)?,
      Self::InnerProduct => left.negative_inner_product(right)?,
    })
  }
}

/// One heap entry ordered by distance, then identifier.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Candidate {
  dist: f64,
  id: u64,
}

impl Eq for Candidate {}

impl Ord for Candidate {
  fn cmp(&self, other: &Self) -> Ordering {
    self
      .dist
      .total_cmp(&other.dist)
      .then_with(|| self.id.cmp(&other.id))
  }
}

impl PartialOrd for Candidate {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

/// In-memory HNSW graph used for building and local search.
pub struct Hnsw {
  metric: VectorMetric,
  m: usize,
  ef_construction: usize,
  max_level: usize,
  dim: usize,
  entry: Option<u64>,
  top_level: usize,
  level_li: Vec<HashMap<u64, Vec<u64>>>,
  vector_li: HashMap<u64, Vec<f32>>,
  tombstone: HashSet<u64>,
}

impl Hnsw {
  /// Creates an empty graph.
  pub fn new(metric: VectorMetric, m: usize, ef_construction: usize, max_level: usize) -> Self {
    let m = m.max(2);
    Self {
      metric,
      m,
      ef_construction: ef_construction.max(m),
      max_level: max_level.max(1),
      dim: 0,
      entry: None,
      top_level: 0,
      level_li: vec![HashMap::new()],
      vector_li: HashMap::new(),
      tombstone: HashSet::new(),
    }
  }

  /// Number of live nodes.
  #[inline]
  pub fn len(&self) -> usize {
    self.vector_li.len().saturating_sub(self.tombstone.len())
  }

  /// Whether the graph has no live node.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.len() == 0
  }

  /// Whether `id` was deleted.
  #[inline]
  pub fn is_tombstone(&self, id: u64) -> bool {
    self.tombstone.contains(&id)
  }

  /// Whether `id` is live.
  #[inline]
  fn is_live(&self, id: u64) -> bool {
    !self.tombstone.contains(&id)
  }

  /// Validates one vector against the graph dimension.
  fn check_dim(&self, vector: &[f32]) -> Result<()> {
    if vector.is_empty() {
      return Err(Error::InvalidVector);
    }
    VectorFloat32Ref::from_f32(vector).map_err(|_| Error::InvalidVector)?;
    if self.dim != 0 && vector.len() != self.dim {
      return Err(Error::InvalidVector);
    }
    Ok(())
  }

  /// Inserts or re-links one vector.
  pub fn insert(&mut self, id: u64, vector: Vec<f32>) -> Result<()> {
    self.check_dim(&vector)?;
    if self.dim == 0 {
      self.dim = vector.len();
    }
    self.tombstone.remove(&id);
    if self.vector_li.contains_key(&id) {
      self.detach(id);
    }
    let level = self.level_for(id);
    self.ensure_level(level);
    self.vector_li.insert(id, vector.clone());

    let Some(entry) = self.entry else {
      self.attach_solo(id, level);
      return Ok(());
    };

    let mut cur = entry;
    let mut layer = self.top_level;
    while layer > level {
      cur = self.greedy(&vector, cur, layer)?;
      layer -= 1;
    }

    let mut layer = level.min(self.top_level);
    loop {
      let candidate_li = self.search_layer(&vector, &[cur], self.ef_construction, layer)?;
      let selected = self.select_neighbor(&candidate_li, self.m, id);
      self.connect(id, &selected, layer)?;
      if let Some((best, _)) = candidate_li.first() {
        cur = *best;
      }
      if layer == 0 {
        break;
      }
      layer -= 1;
    }

    self.attach_solo(id, level);
    if level > self.top_level {
      self.top_level = level;
      self.entry = Some(id);
    }
    Ok(())
  }

  /// Detaches every edge of one node before it is re-inserted.
  fn detach(&mut self, id: u64) {
    for map in &mut self.level_li {
      if let Some(neighbor_li) = map.remove(&id) {
        for neighbor in neighbor_li {
          if let Some(reverse) = map.get_mut(&neighbor) {
            reverse.retain(|candidate| *candidate != id);
          }
        }
      }
    }
    self.vector_li.remove(&id);
    if self.entry == Some(id) {
      self.entry = self
        .level_li
        .iter()
        .rev()
        .find_map(|map| map.keys().next().copied());
    }
  }

  /// Marks one node as deleted without relinking the graph.
  pub fn remove(&mut self, id: u64) {
    if self.vector_li.contains_key(&id) {
      self.tombstone.insert(id);
    }
  }

  /// Searches the `k` nearest live nodes.
  pub fn search(&self, query: &[f32], k: usize, ef_search: usize) -> Result<Vec<(u64, f64)>> {
    self.check_dim(query)?;
    let Some(entry) = self.entry else {
      return Ok(Vec::new());
    };
    if k == 0 {
      return Ok(Vec::new());
    }
    let ef = ef_search.max(k);
    let mut cur = entry;
    let mut layer = self.top_level;
    while layer > 0 {
      cur = self.greedy(query, cur, layer)?;
      layer -= 1;
    }
    let candidate_li = self.search_layer(query, &[cur], ef, 0)?;
    Ok(candidate_li.into_iter().take(k).collect())
  }

  /// Deterministic level assignment from the node identifier.
  fn level_for(&self, id: u64) -> usize {
    let hash = ihash::hash64(&id.to_be_bytes());
    (hash.trailing_zeros() as usize).min(self.max_level)
  }

  /// Grows the level table so `level` exists.
  fn ensure_level(&mut self, level: usize) {
    while self.level_li.len() <= level {
      self.level_li.push(HashMap::new());
    }
  }

  /// Creates the empty adjacency entry of one node at every level it occupies.
  fn attach_solo(&mut self, id: u64, level: usize) {
    for map in self.level_li.iter_mut().take(level + 1) {
      map.entry(id).or_default();
    }
    if self.entry.is_none() {
      self.entry = Some(id);
      self.top_level = level;
    }
  }

  /// Borrows the neighbor slice of one node at one level.
  fn neighbor_li(&self, layer: usize, id: u64) -> &[u64] {
    self
      .level_li
      .get(layer)
      .and_then(|map| map.get(&id))
      .map_or(&[], Vec::as_slice)
  }

  /// Distance between a query and one stored node.
  fn dist(&self, query: &[f32], id: u64) -> Result<f64> {
    let vector = self
      .vector_li
      .get(&id)
      .ok_or(Error::CorruptEntry("graph node has no vector"))?;
    self.metric.distance(query, vector)
  }

  /// Greedy descent to the closest neighbor at one level.
  fn greedy(&self, query: &[f32], start: u64, layer: usize) -> Result<u64> {
    let mut current = start;
    let mut current_dist = self.dist(query, current)?;
    loop {
      let mut improved = false;
      for &neighbor in self.neighbor_li(layer, current) {
        let dist = self.dist(query, neighbor)?;
        if dist < current_dist {
          current = neighbor;
          current_dist = dist;
          improved = true;
        }
      }
      if !improved {
        return Ok(current);
      }
    }
  }

  /// Beam search at one level, collecting `ef` live candidates.
  fn search_layer(
    &self,
    query: &[f32],
    entry_li: &[u64],
    ef: usize,
    layer: usize,
  ) -> Result<Vec<(u64, f64)>> {
    let mut visited = HashSet::new();
    let mut candidate_heap: BinaryHeap<Reverse<Candidate>> = BinaryHeap::new();
    let mut best_heap: BinaryHeap<Candidate> = BinaryHeap::new();
    for &id in entry_li {
      if visited.insert(id) {
        let dist = self.dist(query, id)?;
        candidate_heap.push(Reverse(Candidate { dist, id }));
        if self.is_live(id) {
          best_heap.push(Candidate { dist, id });
          if best_heap.len() > ef {
            best_heap.pop();
          }
        }
      }
    }
    while let Some(Reverse(current)) = candidate_heap.pop() {
      let worst = best_heap.peek().map_or(f64::INFINITY, |item| item.dist);
      if best_heap.len() >= ef && current.dist > worst {
        break;
      }
      for &neighbor in self.neighbor_li(layer, current.id) {
        if !visited.insert(neighbor) {
          continue;
        }
        let dist = self.dist(query, neighbor)?;
        candidate_heap.push(Reverse(Candidate { dist, id: neighbor }));
        if self.is_live(neighbor) {
          let worst = best_heap.peek().map_or(f64::INFINITY, |item| item.dist);
          if best_heap.len() < ef || dist < worst {
            best_heap.push(Candidate { dist, id: neighbor });
            if best_heap.len() > ef {
              best_heap.pop();
            }
          }
        }
      }
    }
    let mut out: Vec<(u64, f64)> = best_heap
      .into_iter()
      .map(|candidate| (candidate.id, candidate.dist))
      .collect();
    out.sort_by(|left, right| left.1.total_cmp(&right.1));
    Ok(out)
  }

  /// Picks the `m` closest candidates, excluding the inserted node.
  fn select_neighbor(&self, candidate_li: &[(u64, f64)], m: usize, exclude: u64) -> Vec<u64> {
    candidate_li
      .iter()
      .filter_map(|(id, _)| (*id != exclude).then_some(*id))
      .take(m)
      .collect()
  }

  /// Adds bidirectional edges and prunes each endpoint back to `m`.
  fn connect(&mut self, id: u64, neighbor_li: &[u64], layer: usize) -> Result<()> {
    let Some(self_list) = self.level_li.get_mut(layer) else {
      return Ok(());
    };
    let list = self_list.entry(id).or_default();
    for &neighbor in neighbor_li {
      if !list.contains(&neighbor) {
        list.push(neighbor);
      }
    }
    for &neighbor in neighbor_li {
      let reverse = self_list.entry(neighbor).or_default();
      if !reverse.contains(&id) {
        reverse.push(id);
      }
    }
    self.prune(id, layer)?;
    for &neighbor in neighbor_li {
      self.prune(neighbor, layer)?;
    }
    Ok(())
  }

  /// Keeps only the `m` nearest neighbors of one node.
  fn prune(&mut self, node: u64, layer: usize) -> Result<()> {
    let Some(vector) = self.vector_li.get(&node).cloned() else {
      return Ok(());
    };
    let Some(map) = self.level_li.get_mut(layer) else {
      return Ok(());
    };
    let mut neighbor_li = map.remove(&node).unwrap_or_default();
    if neighbor_li.len() <= self.m {
      map.insert(node, neighbor_li);
      return Ok(());
    }
    let mut scored = Vec::with_capacity(neighbor_li.len());
    for neighbor in neighbor_li.drain(..) {
      if let Some(other) = self.vector_li.get(&neighbor) {
        scored.push((neighbor, self.metric.distance(&vector, other)?));
      }
    }
    scored.sort_by(|left, right| left.1.total_cmp(&right.1));
    scored.truncate(self.m);
    map.insert(node, scored.into_iter().map(|(id, _)| id).collect());
    Ok(())
  }
}

/// Location of one partitioned vector index inside TiKV.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KvHnsw {
  /// Physical table id.
  pub phys_table_id: i64,
  /// Index id.
  pub index_id: i64,
  /// Mode A isolation scope.
  pub scope_id: Option<ScopeId>,
}

impl KvHnsw {
  /// Validates the physical identity.
  pub fn validate(&self) -> Result<()> {
    if self.phys_table_id < FIRST_USER_PHYS_TABLE_ID {
      return Err(Error::InvalidSpec("physical table id must be >= 1024"));
    }
    if self.index_id < 0 {
      return Err(Error::IdOverflow);
    }
    if self.scope_id == Some(ScopeId(0)) {
      return Err(Error::InvalidSpec("Mode A scope id must be non-zero"));
    }
    Ok(())
  }

  /// Builds the shared `t{phys}_i{index}{scope?}` prefix.
  pub fn base_prefix(&self) -> Result<Vec<u8>> {
    self.validate()?;
    let mut col = Vec::new();
    if let Some(scope) = self.scope_id {
      col.extend_from_slice(&encode_scope_datum(scope.get()));
    }
    Ok(encode_index_key(self.phys_table_id, self.index_id, &col, None).into_vec())
  }

  /// Key of one adjacency row.
  pub fn adjacency_key(&self, level: u8, node: u64) -> Result<Vec<u8>> {
    let mut key = self.base_prefix()?;
    key.push(ADJACENCY_TAG);
    key.push(level);
    key.extend_from_slice(&node.to_be_bytes());
    Ok(key)
  }

  /// Range covering every adjacency row of one level.
  pub fn adjacency_range(&self, level: u8) -> Result<KeyRange> {
    let mut prefix = self.base_prefix()?;
    prefix.push(ADJACENCY_TAG);
    prefix.push(level);
    Ok(KeyRange::prefix_range(&prefix))
  }

  /// Key of one stored vector payload.
  pub fn vector_key(&self, node: u64) -> Result<Vec<u8>> {
    let mut key = self.base_prefix()?;
    key.push(VECTOR_TAG);
    key.extend_from_slice(&node.to_be_bytes());
    Ok(key)
  }

  /// Key of one tombstone row.
  pub fn tombstone_key(&self, node: u64) -> Result<Vec<u8>> {
    let mut key = self.base_prefix()?;
    key.push(TOMBSTONE_TAG);
    key.extend_from_slice(&node.to_be_bytes());
    Ok(key)
  }

  /// Range covering every tombstone row of this index.
  pub fn tombstone_range(&self) -> Result<KeyRange> {
    let mut prefix = self.base_prefix()?;
    prefix.push(TOMBSTONE_TAG);
    Ok(KeyRange::prefix_range(&prefix))
  }
}

/// Pending online graph merges.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeltaQueue {
  spec: KvHnsw,
  pending_li: Vec<u64>,
}

impl DeltaQueue {
  /// Creates an empty queue for one vector index.
  #[inline]
  pub fn new(spec: KvHnsw) -> Self {
    Self {
      spec,
      pending_li: Vec::new(),
    }
  }

  /// Borrows the index location.
  #[inline]
  pub fn spec(&self) -> &KvHnsw {
    &self.spec
  }

  /// Appends one node to merge.
  #[inline]
  pub fn enqueue(&mut self, node: u64) {
    self.pending_li.push(node);
  }

  /// Removes and returns up to `limit` pending nodes.
  pub fn take_batch(&mut self, limit: usize) -> Vec<u64> {
    let take = limit.min(self.pending_li.len());
    self.pending_li.drain(..take).collect()
  }

  /// Removes and returns up to `limit` pending nodes from an async worker.
  pub async fn drain_async(&mut self, limit: usize) -> Vec<u64> {
    self.take_batch(limit)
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

/// In-core cache of the immutable upper layers.
pub struct UpperLayerCache {
  entry: BoundedLru<u64, Vec<u64>>,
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
  pub fn get(&self, node: u64) -> Option<Vec<u64>> {
    self.entry.get(&node)
  }

  /// Inserts or refreshes one neighbor list.
  #[inline]
  pub fn insert(&self, node: u64, neighbor_li: Vec<u64>) {
    self.entry.insert(node, neighbor_li);
  }

  /// Drops one node.
  #[inline]
  pub fn remove(&self, node: u64) -> Option<Vec<u64>> {
    self.entry.remove(&node)
  }

  /// Number of cached nodes.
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

/// KV-backed HNSW index that wires the graph, delta queue and upper-layer
/// cache together.
///
/// The writer persists vector and adjacency rows, enqueues the node for a
/// low-priority merge, and a worker drains the delta into the in-core caches.
/// Search walks the cached graph and falls back to every flushed vector so a
/// partially merged graph still returns `k` live candidates.
pub struct KvHnswIndex<B: KvClient> {
  backend: B,
  spec: KvHnsw,
  metric: VectorMetric,
  delta: DeltaQueue,
  upper: UpperLayerCache,
  vector_cache: BoundedLru<u64, Vec<f32>>,
  entry: Option<u64>,
  tombstone: HashSet<u64>,
  dim: usize,
}

impl<B: KvClient> KvHnswIndex<B> {
  /// Creates an index over `backend` with the given metric and cache capacity.
  pub fn new(backend: B, spec: KvHnsw, metric: VectorMetric, cache_cap: usize) -> Result<Self> {
    spec.validate()?;
    Ok(Self {
      backend,
      delta: DeltaQueue::new(spec.clone()),
      spec,
      metric,
      upper: UpperLayerCache::new(cache_cap)?,
      vector_cache: BoundedLru::new(cache_cap)?,
      entry: None,
      tombstone: HashSet::new(),
      dim: 0,
    })
  }

  /// Queues one node for the background merge.
  #[inline]
  pub fn enqueue(&mut self, node: u64) {
    self.delta.enqueue(node);
  }

  /// Number of queued nodes.
  #[inline]
  pub fn delta_len(&self) -> usize {
    self.delta.len()
  }

  /// Persists one vector and its level-0 adjacency, then caches both.
  pub async fn put_node(&mut self, node: u64, vector: &[f32], neighbor_li: &[u64]) -> Result<()> {
    if vector.is_empty() || (self.dim != 0 && vector.len() != self.dim) {
      return Err(Error::InvalidVector);
    }
    self.dim = vector.len();
    let vector_raw = encode_vector(vector)?;
    let adjacency_raw = encode_adjacency(neighbor_li);
    let pair_li = [
      (self.spec.vector_key(node)?, vector_raw),
      (self.spec.adjacency_key(0, node)?, adjacency_raw),
    ];
    put_pair_li(&self.backend, &pair_li).await?;
    self.vector_cache.insert(node, vector.to_vec());
    self.upper.insert(node, neighbor_li.to_vec());
    if self.entry.is_none() {
      self.entry = Some(node);
    }
    Ok(())
  }

  /// Persists a tombstone for one node.
  pub async fn mark_tombstone(&mut self, node: u64) -> Result<()> {
    let key = self.spec.tombstone_key(node)?;
    put_pair_li(&self.backend, &[(key, TOMBSTONE_VALUE.to_vec())]).await?;
    self.tombstone.insert(node);
    Ok(())
  }

  /// Drains up to `limit` queued nodes and merges them into the caches.
  pub async fn flush_delta(&mut self, limit: usize) -> Result<usize> {
    let node_li = self.delta.drain_async(limit).await;
    for node in &node_li {
      if let Some(raw) = get_one(&self.backend, &self.spec.vector_key(*node)?).await? {
        self.vector_cache.insert(*node, decode_vector(&raw)?);
      }
      if let Some(raw) = get_one(&self.backend, &self.spec.adjacency_key(0, *node)?).await? {
        self.upper.insert(*node, decode_adjacency(&raw)?);
      }
      if get_one(&self.backend, &self.spec.tombstone_key(*node)?)
        .await?
        .is_some()
      {
        self.tombstone.insert(*node);
      }
      if self.entry.is_none() {
        self.entry = Some(*node);
      }
    }
    Ok(node_li.len())
  }

  /// Searches the merged cache for the `k` nearest live nodes.
  pub async fn search(&self, query: &[f32], k: usize, ef_search: usize) -> Result<Vec<(u64, f64)>> {
    if query.is_empty() || self.dim == 0 || query.len() != self.dim || k == 0 {
      return Err(Error::InvalidVector);
    }
    let mut seen = HashSet::new();
    let mut out: Vec<(u64, f64)> = Vec::new();

    // Walk the cached graph from the entry point.
    if let Some(entry) = self.entry
      && self.vector_cache.contains(&entry)
    {
      let ef = ef_search.max(k);
      let mut candidate_heap: BinaryHeap<Reverse<Candidate>> = BinaryHeap::new();
      let mut best_heap: BinaryHeap<Candidate> = BinaryHeap::new();
      let dist = self.cached_dist(query, entry)?;
      seen.insert(entry);
      candidate_heap.push(Reverse(Candidate { dist, id: entry }));
      if !self.tombstone.contains(&entry) {
        best_heap.push(Candidate { dist, id: entry });
      }
      while let Some(Reverse(current)) = candidate_heap.pop() {
        let worst = best_heap.peek().map_or(f64::INFINITY, |item| item.dist);
        if best_heap.len() >= ef && current.dist > worst {
          break;
        }
        if let Some(neighbor_li) = self.upper.get(current.id) {
          for neighbor in neighbor_li {
            if !seen.insert(neighbor) {
              continue;
            }
            let Ok(dist) = self.cached_dist(query, neighbor) else {
              continue;
            };
            candidate_heap.push(Reverse(Candidate { dist, id: neighbor }));
            if !self.tombstone.contains(&neighbor) {
              let worst = best_heap.peek().map_or(f64::INFINITY, |item| item.dist);
              if best_heap.len() < ef || dist < worst {
                best_heap.push(Candidate { dist, id: neighbor });
                if best_heap.len() > ef {
                  best_heap.pop();
                }
              }
            }
          }
        }
      }
      out = best_heap
        .into_iter()
        .map(|candidate| (candidate.id, candidate.dist))
        .collect();
      out.sort_by(|left, right| left.1.total_cmp(&right.1));
    }

    // Fall back to every flushed vector so a partially merged graph still
    // returns `k` live candidates.
    if out.len() < k {
      let mut fallback: Vec<(u64, f64)> = Vec::new();
      self.vector_cache.for_each(|id, vector| {
        if self.tombstone.contains(id) || out.iter().any(|(found, _)| found == id) {
          return;
        }
        if let Ok(dist) = self.metric.distance(query, vector) {
          fallback.push((*id, dist));
        }
      });
      fallback.sort_by(|left, right| left.1.total_cmp(&right.1));
      out.extend(fallback);
    }
    out.truncate(k);
    Ok(out)
  }

  /// Distance of one cached vector to the query.
  fn cached_dist(&self, query: &[f32], id: u64) -> Result<f64> {
    let vector = self
      .vector_cache
      .get(&id)
      .ok_or(Error::CorruptEntry("vector missing from cache"))?;
    self.metric.distance(query, &vector)
  }
}

/// One logical key/value pair committed by a vector index.
type RawPair = (Vec<u8>, Vec<u8>);

/// Writes one pair list in a single transaction.
async fn put_pair_li<B: KvClient>(backend: &B, pair_li: &[RawPair]) -> Result<()> {
  let Some((primary, _)) = pair_li.first() else {
    return Ok(());
  };
  let now = Instant::now();
  let budget = TimeoutBudget::empty();
  let start_ts = backend.tso().await?;
  let mutation_li = pair_li
    .iter()
    .map(|(key, value)| MutationEntry::put(key, value))
    .collect();
  let key_li: Vec<Vec<u8>> = pair_li.iter().map(|(key, _)| key.clone()).collect();
  let prewrite = match backend
    .prewrite(PrewriteReq {
      mutation_li,
      primary: primary.clone(),
      secondary_li: Vec::new(),
      start_ts,
      lock_ttl: DEFAULT_LOCK_TTL_MS,
      txn_size: pair_li.len() as u64,
      min_commit_ts: 0,
      try_one_pc: true,
      use_async_commit: false,
      max_commit_ts: 0,
      for_update_ts: 0,
      txn_source: 0,
      budget,
      now,
      request_source: None,
    })
    .await
  {
    Ok(prewrite) => prewrite,
    Err(err) => {
      rollback_hnsw_key_li(backend, key_li, start_ts, budget, now).await;
      return Err(err.into());
    }
  };
  if prewrite.one_pc_commit_ts != 0 {
    return Ok(());
  }
  let commit_ts = match backend.tso().await {
    Ok(ts) => ts.max(prewrite.min_commit_ts),
    Err(err) => {
      rollback_hnsw_key_li(backend, key_li, start_ts, budget, now).await;
      return Err(err.into());
    }
  };
  let commit = backend
    .commit(CommitReq {
      key_li: key_li.clone(),
      start_ts,
      commit_ts,
      primary: primary.clone(),
      budget,
      now,
      request_source: None,
    })
    .await;
  if commit.is_err() {
    rollback_hnsw_key_li(backend, key_li, start_ts, budget, now).await;
  }
  commit?;
  Ok(())
}

/// Best-effort rollback of failed HNSW prewrite locks.
async fn rollback_hnsw_key_li<B: KvClient>(
  backend: &B,
  key_li: Vec<Vec<u8>>,
  start_ts: u64,
  budget: TimeoutBudget,
  now: Instant,
) {
  let _ = backend
    .rollback(RollbackReq {
      key_li,
      start_ts,
      for_update_ts: 0,
      budget,
      now,
    })
    .await;
}

/// Reads one key at a fresh snapshot.
async fn get_one<B: KvClient>(backend: &B, key: &[u8]) -> Result<Option<Vec<u8>>> {
  let now = Instant::now();
  let budget = TimeoutBudget::empty();
  let ts = backend.tso().await?;
  let got = backend
    .get(GetReq {
      key_li: vec![key.to_vec()],
      ts,
      mode: ReadMode::Leader,
      budget,
      now,
      request_source: None,
    })
    .await?;
  Ok(got.into_iter().next().flatten())
}
