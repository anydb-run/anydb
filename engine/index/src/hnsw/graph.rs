//! In-memory HNSW graph used to build and merge KV-backed indexes.

use core::cmp::Reverse;
use std::collections::BinaryHeap;

use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  error::{Error, Result},
  hnsw::metric::{Candidate, VectorMetric, ord_distance, validate_vector},
};

/// One HNSW graph.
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

  /// Vector dimension, or zero for an empty graph.
  #[inline]
  pub fn dim(&self) -> usize {
    self.dim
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

  /// Maximum degree of one level; level zero keeps `2 * M`.
  #[inline]
  fn max_degree(&self, layer: usize) -> usize {
    if layer == 0 { self.m * 2 } else { self.m }
  }

  /// Validates one vector against the graph dimension.
  fn check_dim(&self, vector: &[f32]) -> Result<()> {
    validate_vector(vector)?;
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

    let Some(entry) = self.entry else {
      self.vector_li.insert(id, vector);
      self.attach_solo(id, level);
      return Ok(());
    };

    let mut cur = entry;
    let mut layer = self.top_level;
    while layer > level {
      cur = self.greedy(&vector, cur, layer)?;
      layer -= 1;
    }

    let mut selected_li: Vec<(usize, Vec<u64>)> = Vec::with_capacity(level + 1);
    let mut layer = level.min(self.top_level);
    loop {
      let candidate_li = self.search_layer(&vector, &[cur], self.ef_construction, layer)?;
      let selected = self.select_neighbor(&candidate_li, self.max_degree(layer), id);
      if let Some((best, _)) = candidate_li.first() {
        cur = *best;
      }
      selected_li.push((layer, selected));
      if layer == 0 {
        break;
      }
      layer -= 1;
    }

    self.vector_li.insert(id, vector);
    self.attach_solo(id, level);
    for (layer, selected) in selected_li {
      self.connect(id, &selected, layer)?;
    }
    if level > self.top_level {
      self.top_level = level;
      self.entry = Some(id);
    }
    Ok(())
  }

  /// Detaches every edge of one node before it is re-inserted.
  fn detach(&mut self, id: u64) {
    for map in &mut self.level_li {
      map.remove(&id);
      for neighbor_li in map.values_mut() {
        neighbor_li.retain(|neighbor| *neighbor != id);
      }
    }
    self.vector_li.remove(&id);
    if self.entry == Some(id) {
      let (top_level, entry) = self
        .level_li
        .iter()
        .enumerate()
        .rev()
        .find_map(|(level, map)| map.keys().min().copied().map(|id| (level, Some(id))))
        .unwrap_or((0, None));
      self.top_level = top_level;
      self.entry = entry;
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

  /// Deterministic level assignment with a `1 / M` decay per level.
  fn level_for(&self, id: u64) -> usize {
    let mut hash = ihash::hash64(&id.to_be_bytes());
    let m = self.m as u64;
    let mut level = 0;
    while level < self.max_level && hash.is_multiple_of(m) {
      level += 1;
      hash /= m;
    }
    level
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
    Ok(self.metric.distance(query, vector))
  }

  /// Greedy descent to the closest neighbor at one level.
  fn greedy(&self, query: &[f32], start: u64, layer: usize) -> Result<u64> {
    let mut current = start;
    let mut current_dist = self.dist(query, current)?;
    loop {
      let mut improved = false;
      for &neighbor in self.neighbor_li(layer, current) {
        let Ok(dist) = self.dist(query, neighbor) else {
          continue;
        };
        if ord_distance(dist) < ord_distance(current_dist) {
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
        let Ok(dist) = self.dist(query, id) else {
          continue;
        };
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
      let worst = best_heap
        .peek()
        .map_or(f64::INFINITY, |item| ord_distance(item.dist));
      if best_heap.len() >= ef && ord_distance(current.dist) > worst {
        break;
      }
      for &neighbor in self.neighbor_li(layer, current.id) {
        if !visited.insert(neighbor) {
          continue;
        }
        let Ok(dist) = self.dist(query, neighbor) else {
          continue;
        };
        let worst = best_heap
          .peek()
          .map_or(f64::INFINITY, |item| ord_distance(item.dist));
        // A candidate farther than the current worst cannot improve the beam;
        // skipping its enqueue keeps the heap bounded without changing the
        // reachable live set already visited.
        if best_heap.len() < ef || ord_distance(dist) <= worst {
          candidate_heap.push(Reverse(Candidate { dist, id: neighbor }));
        }
        if self.is_live(neighbor) && (best_heap.len() < ef || ord_distance(dist) < worst) {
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

  /// Picks the `degree` closest candidates, excluding the inserted node.
  fn select_neighbor(&self, candidate_li: &[(u64, f64)], degree: usize, exclude: u64) -> Vec<u64> {
    candidate_li
      .iter()
      .filter_map(|(id, _)| (*id != exclude).then_some(*id))
      .take(degree)
      .collect()
  }

  /// Adds bidirectional edges and prunes each endpoint back to its degree cap.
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

  /// Keeps only the nearest neighbors of one node.
  fn prune(&mut self, node: u64, layer: usize) -> Result<()> {
    let vector_li = &self.vector_li;
    let Some(vector) = vector_li.get(&node) else {
      return Ok(());
    };
    let degree = self.max_degree(layer);
    let Some(map) = self.level_li.get_mut(layer) else {
      return Ok(());
    };
    let Some(mut neighbor_li) = map.remove(&node) else {
      return Ok(());
    };
    if neighbor_li.len() > degree {
      let mut scored: Vec<(u64, f64)> = neighbor_li
        .drain(..)
        .filter_map(|neighbor| {
          vector_li
            .get(&neighbor)
            .map(|other| (neighbor, self.metric.distance(vector, other)))
        })
        .collect();
      scored.sort_by(|left, right| ord_distance(left.1).total_cmp(&ord_distance(right.1)));
      scored.truncate(degree);
      neighbor_li = scored.into_iter().map(|(id, _)| id).collect();
    }
    map.insert(node, neighbor_li);
    Ok(())
  }

  /// Loads one already persisted node without relinking it.
  pub(crate) fn hydrate_node(
    &mut self,
    id: u64,
    vector: Vec<f32>,
    level: usize,
    adjacency: Vec<(u8, Vec<u64>)>,
  ) -> Result<()> {
    self.check_dim(&vector)?;
    if self.dim == 0 {
      self.dim = vector.len();
    }
    self.ensure_level(level);
    for map in self.level_li.iter_mut().take(level + 1) {
      map.entry(id).or_default();
    }
    for (raw_level, neighbor_li) in adjacency {
      let raw_level = usize::from(raw_level);
      if raw_level > level {
        continue;
      }
      self.ensure_level(raw_level);
      if let Some(map) = self.level_li.get_mut(raw_level) {
        map.insert(id, neighbor_li);
      }
    }
    self.vector_li.insert(id, vector);
    Ok(())
  }

  /// Highest-level live node, or `None` for an empty graph.
  ///
  /// Ties at one level resolve to the smallest identifier so every node
  /// persists the same entry point.
  pub(crate) fn best_entry(&self) -> Option<(u64, usize)> {
    self
      .level_li
      .iter()
      .enumerate()
      .rev()
      .find_map(|(level, map)| {
        map
          .keys()
          .filter(|id| self.vector_li.contains_key(*id) && !self.tombstone.contains(*id))
          .min()
          .copied()
          .map(|id| (id, level))
      })
  }

  /// Rebuilds a missing entry point from the highest live level.
  pub(crate) fn ensure_entry(&mut self) {
    if self.entry.is_none()
      && let Some((id, level)) = self.best_entry()
    {
      self.entry = Some(id);
      self.top_level = level;
    }
  }

  /// Applies the persisted entry point and top level.
  pub(crate) fn set_entry(&mut self, entry: Option<u64>, top_level: usize) {
    if let Some(entry) = entry
      && self.vector_li.contains_key(&entry)
    {
      self.entry = Some(entry);
      self.top_level = top_level.min(self.level_li.len().saturating_sub(1));
    }
  }

  /// Stored vectors.
  pub(crate) const fn vector_li(&self) -> &HashMap<u64, Vec<f32>> {
    &self.vector_li
  }

  /// Adjacency maps by level.
  pub(crate) fn level_li(&self) -> &[HashMap<u64, Vec<u64>>] {
    &self.level_li
  }
}
