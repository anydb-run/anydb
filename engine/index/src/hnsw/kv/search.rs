//! HNSW reads: greedy descent, layer search and the bounded fallback.

use core::cmp::Reverse;
use std::{collections::BinaryHeap, rc::Rc};

use anydb_base::TimeoutBudget;
use anydb_spi_kv::{KvStore, KvTxn};
use hlc_clock::HlcTs;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use ordkey::{next_key, prefix_end};

use super::{KvHnswIndex, NodeData, ReadCtx, SCAN_PAGE};
use crate::{
  error::{Error, Result, budget_deadline},
  hnsw::{
    codec::{HnswConfig, KvHnsw, decode_vector},
    graph::level_of,
    metric::{Candidate, ord_distance, validate_vector},
  },
};

/// Bound on nodes visited by the bounded search fallback.
const SEARCH_FALLBACK_CAP: usize = 1_024;

impl<B: KvStore> KvHnswIndex<B> {
  /// Searches at a fresh snapshot timestamp.
  pub async fn search(
    &self,
    query: &[f32],
    k: usize,
    ef_search: usize,
    budget: TimeoutBudget,
  ) -> Result<Vec<(u64, f64)>> {
    let deadline = budget_deadline(budget)?;
    let txn = self.backend.begin(deadline).await?;
    let snapshot_ts = txn.start_ts();
    let res = self
      .search_at(query, k, ef_search, snapshot_ts, budget)
      .await;
    match res {
      Ok(hits) => {
        txn.rollback().await?;
        Ok(hits)
      }
      Err(err) => {
        let _ = txn.rollback().await;
        Err(err)
      }
    }
  }

  /// Searches at `snapshot_ts`, loading every missing row from storage at that
  /// same snapshot.
  pub async fn search_at(
    &self,
    query: &[f32],
    k: usize,
    ef_search: usize,
    snapshot_ts: HlcTs,
    budget: TimeoutBudget,
  ) -> Result<Vec<(u64, f64)>> {
    validate_vector(query)?;
    if k == 0 {
      return Ok(Vec::new());
    }
    let ctx = ReadCtx::read(snapshot_ts, budget);
    let (config, state) = self.load_meta(ctx).await?;
    let Some(config) = config else {
      return Ok(Vec::new());
    };
    if config.dim == 0 {
      return Ok(Vec::new());
    }
    if query.len() != config.dim {
      return Err(Error::InvalidVector);
    }
    let ef = ef_search.max(k);
    let pending_live_li = if state.delta_empty {
      Vec::new()
    } else {
      self.pending_live_at(query, k, config, ctx).await?
    };
    let mut out = Vec::new();
    let mut start = state.entry;
    if let Some(entry) = state.entry {
      let live = self
        .entry_live(Some(query), (entry, state.top_level), config, None, ctx)
        .await?;
      if let Some((entry, top_level)) = live {
        start = Some(entry);
        let mut cur = entry;
        let mut layer = top_level;
        while layer > 0 {
          cur = self.greedy_at(query, cur, layer, ctx).await?;
          layer -= 1;
        }
        out = self.search_layer_at(query, cur, ef, 0, ctx).await?;
      }
    }
    // A partially merged graph may yield fewer live neighbours than the
    // caller asked for; a bounded walk from the live entry recovers them
    // without materializing the whole vector stream.
    let mut seen: HashSet<u64> = out.iter().map(|(id, _)| *id).collect();
    if out.len() < k
      && let Some(entry) = start
    {
      let fallback = self.fallback_at(query, entry, k, ctx).await?;
      for (id, dist) in fallback {
        if seen.insert(id) {
          out.push((id, dist));
        }
      }
    }
    // Unflushed nodes live only in the pending-merge queue, so the paged scan
    // is merged into the result to make a fresh insert searchable immediately.
    for (id, dist) in pending_live_li {
      if seen.insert(id) {
        out.push((id, dist));
      }
    }
    out.sort_by(|left, right| ord_distance(left.1).total_cmp(&ord_distance(right.1)));
    out.truncate(k);
    Ok(out)
  }

  /// Greedy descent to the closest neighbor at one level.
  ///
  /// Each hop loads the current adjacency together with every neighbor vector
  /// in one round trip, so moving to the best neighbor never reloads the node
  /// it just arrived from.
  pub(super) async fn greedy_at(
    &self,
    query: &[f32],
    start: u64,
    layer: usize,
    ctx: ReadCtx<'_>,
  ) -> Result<u64> {
    let mut current = start;
    let mut data_li = self.load_node_li(layer, &[start], ctx).await?;
    let Some(data) = data_li.remove(&start) else {
      return Ok(start);
    };
    let Some(vector) = data.vector else {
      return Ok(start);
    };
    let mut current_dist = self.metric.distance(query, &vector);
    let mut neighbor_li = data.neighbor_li.unwrap_or_default();
    loop {
      if neighbor_li.is_empty() {
        return Ok(current);
      }
      let mut data_li = self.load_node_li(layer, &neighbor_li, ctx).await?;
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
      let Some(data) = data_li.remove(&best) else {
        return Ok(current);
      };
      current = best;
      current_dist = best_dist;
      neighbor_li = data.neighbor_li.unwrap_or_default();
    }
  }

  /// Beam search at one level.
  pub(super) async fn search_layer_at(
    &self,
    query: &[f32],
    entry: u64,
    ef: usize,
    layer: usize,
    ctx: ReadCtx<'_>,
  ) -> Result<Vec<(u64, f64)>> {
    let mut visited = HashSet::new();
    let mut candidate_heap: BinaryHeap<Reverse<Candidate>> = BinaryHeap::new();
    let mut best_heap: BinaryHeap<Candidate> = BinaryHeap::new();
    // Keep every row this search already loaded for the lifetime of the walk:
    // a node that was part of a frontier batch is never fetched again when the
    // beam later pops it, even with a tiny cache.
    let entry_data = self.load_node_li(layer, &[entry], ctx).await?;
    let mut known: HashMap<u64, NodeData> = HashMap::with_capacity(ef.saturating_mul(2));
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
    known.extend(entry_data);
    while let Some(Reverse(current)) = candidate_heap.pop() {
      let worst = best_heap
        .peek()
        .map_or(f64::INFINITY, |item| ord_distance(item.dist));
      if best_heap.len() >= ef && ord_distance(current.dist) > worst {
        break;
      }
      let data = match known.remove(&current.id) {
        Some(data) => data,
        None => self
          .load_node_li(layer, &[current.id], ctx)
          .await?
          .remove(&current.id)
          .unwrap_or_default(),
      };
      let Some(neighbor_li) = data.neighbor_li else {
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
      // One batched round trip fetches every frontier vector, adjacency row
      // and tombstone at once.
      known.extend(self.load_node_li(layer, &frontier, ctx).await?);
      for neighbor in frontier {
        let Some(data) = known.get(&neighbor) else {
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

  /// Walks at most [`SEARCH_FALLBACK_CAP`] nodes from `entry`, keeping the
  /// `k` closest live vectors in a bounded heap.
  ///
  /// The walk is bounded by a constant, so a sparse graph never degrades a
  /// search into a full vector-table scan.
  async fn fallback_at(
    &self,
    query: &[f32],
    entry: u64,
    k: usize,
    ctx: ReadCtx<'_>,
  ) -> Result<Vec<(u64, f64)>> {
    let mut heap: BinaryHeap<Candidate> = BinaryHeap::with_capacity(k.saturating_add(1));
    let mut visited: HashSet<u64> = HashSet::new();
    visited.insert(entry);
    let mut frontier = vec![entry];
    let mut visited_n = 0_usize;
    while !frontier.is_empty() && visited_n < SEARCH_FALLBACK_CAP {
      let data_li = self.load_node_li(0, &frontier, ctx).await?;
      let mut next = Vec::new();
      for node in frontier.drain(..) {
        visited_n += 1;
        let Some(data) = data_li.get(&node) else {
          continue;
        };
        if !data.tombstone
          && let Some(vector) = &data.vector
          && vector.len() == query.len()
        {
          let candidate = Candidate {
            dist: self.metric.distance(query, vector),
            id: node,
          };
          if heap.len() < k {
            heap.push(candidate);
          } else if let Some(worst) = heap.peek()
            && candidate < *worst
          {
            heap.pop();
            heap.push(candidate);
          }
        }
        let Some(neighbor_li) = &data.neighbor_li else {
          continue;
        };
        for neighbor in neighbor_li.iter() {
          if visited_n + next.len() >= SEARCH_FALLBACK_CAP {
            break;
          }
          if visited.insert(*neighbor) {
            next.push(*neighbor);
          }
        }
      }
      frontier = next;
    }
    Ok(
      heap
        .into_sorted_vec()
        .into_iter()
        .map(|candidate| (candidate.id, candidate.dist))
        .collect(),
    )
  }

  /// Resolves the live entry point, migrating a tombstoned entry to its
  /// nearest live neighbor.
  ///
  /// `reference` is the query vector for a search and `None` for a merge,
  /// which falls back to the stored entry vector. When every direct neighbor
  /// is tombstoned, a paged scan recovers a live entry anywhere in the graph,
  /// so a deleted neighborhood can never strand a live graph.
  pub(super) async fn entry_live(
    &self,
    reference: Option<&[f32]>,
    entry: (u64, usize),
    config: HnswConfig,
    known_pending: Option<&HashSet<u64>>,
    ctx: ReadCtx<'_>,
  ) -> Result<Option<(u64, usize)>> {
    let (entry, top_level) = entry;
    let entry_level = level_of(entry, config.m, config.max_level);
    let top = top_level.min(config.max_level).max(entry_level);
    let data = self
      .load_node_li(top, &[entry], ctx)
      .await?
      .remove(&entry)
      .unwrap_or_default();
    if !data.tombstone && usable_vector(data.vector.as_deref(), config.dim) {
      return Ok(Some((entry, entry_level)));
    }
    let reference: Option<Rc<[f32]>> = reference.map(Rc::from).or(data.vector.clone());
    // Every level of the entry is read in one round trip; the loop below then
    // only fetches the live neighbors of each layer.
    let level_li: Vec<u8> = (0..=top)
      .rev()
      .map(|layer| u8::try_from(layer).map_err(|_| Error::IdOverflow))
      .collect::<Result<_>>()?;
    let mut adjacency_li = self.adjacency_li_at(entry, &level_li, ctx).await?;
    if let Some(top_level) = u8::try_from(top).ok()
      && let Some(neighbor_li) = data.neighbor_li.clone()
    {
      adjacency_li.insert(top_level, neighbor_li);
    }
    let mut best: Option<(u64, usize, f64)> = None;
    for layer in (0..=top).rev() {
      let layer_u8 = u8::try_from(layer).map_err(|_| Error::IdOverflow)?;
      let Some(neighbor_li) = adjacency_li.remove(&layer_u8) else {
        continue;
      };
      let data_li = self.load_node_li(layer, &neighbor_li, ctx).await?;
      for neighbor in neighbor_li.iter() {
        let Some(data) = data_li.get(neighbor) else {
          continue;
        };
        if data.tombstone {
          continue;
        }
        let Some(vector) = data
          .vector
          .as_deref()
          .filter(|vector| config.dim == 0 || vector.len() == config.dim)
        else {
          continue;
        };
        let level = level_of(*neighbor, config.m, config.max_level);
        let dist = match &reference {
          Some(reference) => self.metric.distance(reference, vector),
          None => 0.0,
        };
        // Prefer the highest live level so one tombstoned entry cannot
        // collapse the whole graph onto level zero; distance and the smallest
        // identifier break ties deterministically.
        let replace = match best {
          None => true,
          Some((best_id, best_level, best_dist)) => {
            level > best_level
              || (level == best_level
                && (ord_distance(dist) < ord_distance(best_dist)
                  || (ord_distance(dist) == ord_distance(best_dist) && *neighbor < best_id)))
          }
        };
        if replace {
          best = Some((*neighbor, level, dist));
        }
      }
    }
    if best.is_none() {
      return match known_pending {
        Some(pending_set) => self.entry_fallback(config, pending_set, ctx).await,
        None => {
          let pending_set = self.pending_id_set_at(ctx).await?;
          self.entry_fallback(config, &pending_set, ctx).await
        }
      };
    }
    Ok(best.map(|(neighbor, level, _)| (neighbor, level)))
  }

  /// Loads only the node identifiers currently sitting in `delta_prefix()` for
  /// slow entry recovery (`entry_fallback`).
  async fn pending_id_set_at(&self, ctx: ReadCtx<'_>) -> Result<HashSet<u64>> {
    let prefix = self.delta_prefix();
    let end =
      prefix_end(&prefix).ok_or(Error::CorruptEntry("delta prefix has no upper bound"))?;
    let mut cursor = prefix.clone();
    let mut pending_set = HashSet::new();
    loop {
      let pair_li = self
        .scan_page(cursor.clone(), end.clone(), SCAN_PAGE, ctx)
        .await?;
      let exhausted = pair_li.len() < SCAN_PAGE as usize;
      for (key, _) in &pair_li {
        pending_set.insert(KvHnsw::node_of(&prefix, key)?);
      }
      if exhausted {
        break;
      }
      let Some(last) = pair_li.last().map(|(key, _)| key.clone()) else {
        break;
      };
      let next = next_key(&last);
      if next <= cursor {
        break;
      }
      cursor = next;
    }
    Ok(pending_set)
  }

  /// Recovers a live entry by paging over persisted vector rows.
  ///
  /// Tombstoned rows may linger until a merge cleans them, so each page is
  /// validated against the snapshot before accepting a candidate. The highest
  /// merged live level wins, then the smallest identifier, mirroring the direct
  /// neighbour choice. Unmerged queue nodes are never promoted while any merged
  /// live node exists, because their empty adjacency would strand the graph; a
  /// graph holding only pending nodes still recovers one of them. Paging bounds
  /// memory instead of dropping the entry once a fixed number of tombstones has
  /// been visited.
  pub(super) async fn entry_fallback(
    &self,
    config: HnswConfig,
    pending_set: &HashSet<u64>,
    ctx: ReadCtx<'_>,
  ) -> Result<Option<(u64, usize)>> {
    let mut pending_best: Option<(u64, usize)> = None;
    // Probe adjacency rows from the highest level downward so a deleted top
    // entry promotes a live node at its true highest level instead of falling
    // back to a level-0 node whose empty upper adjacency would degrade the
    // whole graph to a single layer.
    for level in (0..=config.max_level).rev() {
      let Ok(level_u8) = u8::try_from(level) else {
        break;
      };
      let prefix = self.adjacency_level_prefix(level_u8);
      let end = prefix_end(&prefix)
        .ok_or(Error::CorruptEntry("adjacency level prefix has no upper bound"))?;
      let mut cursor = prefix.clone();
      let mut best: Option<u64> = None;
      loop {
        let pair_li = self
          .scan_page(cursor.clone(), end.clone(), SCAN_PAGE, ctx)
          .await?;
        let exhausted = pair_li.len() < SCAN_PAGE as usize;
        if !pair_li.is_empty() {
          let mut node_li = Vec::with_capacity(pair_li.len());
          for (key, _) in &pair_li {
            node_li.push(KvHnsw::node_of(&prefix, key)?);
          }
          let mut key_li = Vec::with_capacity(node_li.len() * 2);
          for &node in &node_li {
            key_li.push(self.vector_key(node));
            key_li.push(self.tombstone_key(node));
          }
          let value_li = self.batch_get_at(&key_li, Some(ctx.ts), ctx.budget).await?;
          let mut value_li = value_li.into_iter();
          for node in node_li {
            let vector_raw = value_li.next().flatten();
            let tombstone = value_li.next().flatten().is_some();
            if tombstone {
              continue;
            }
            let Some(raw) = vector_raw else {
              continue;
            };
            let vector = decode_vector(&raw)?;
            if !usable_vector(Some(&vector), config.dim) {
              continue;
            }
            let node_level = level_of(node, config.m, config.max_level);
            if pending_set.contains(&node) {
              if prefers_node(node, node_level, pending_best) {
                pending_best = Some((node, node_level));
              }
            } else if best.is_none_or(|current| node < current) {
              best = Some(node);
            }
          }
        }
        if exhausted {
          break;
        }
        let Some(last) = pair_li.last().map(|(key, _)| key.clone()) else {
          break;
        };
        let next = next_key(&last);
        if next <= cursor {
          break;
        }
        cursor = next;
      }
      if let Some(node) = best {
        return Ok(Some((node, level)));
      }
    }
    Ok(pending_best)
  }

  /// Scans live vectors still queued for merge and keeps the `k` closest.
  ///
  /// Uses a dedicated vector+tombstone batch fetch (0 adjacency key reads) and
  /// retains only a bounded top-`k` heap in O(k) memory.
  async fn pending_live_at(
    &self,
    query: &[f32],
    k: usize,
    config: HnswConfig,
    ctx: ReadCtx<'_>,
  ) -> Result<Vec<(u64, f64)>> {
    let prefix = self.delta_prefix();
    let end =
      prefix_end(&prefix).ok_or(Error::CorruptEntry("delta prefix has no upper bound"))?;
    let mut cursor = prefix.clone();
    let mut best: BinaryHeap<Candidate> = BinaryHeap::with_capacity(k.saturating_add(1));
    loop {
      let pair_li = self
        .scan_page(cursor.clone(), end.clone(), SCAN_PAGE, ctx)
        .await?;
      let exhausted = pair_li.len() < SCAN_PAGE as usize;
      if !pair_li.is_empty() {
        let mut node_li = Vec::with_capacity(pair_li.len());
        for (key, _) in &pair_li {
          node_li.push(KvHnsw::node_of(&prefix, key)?);
        }
        let data_li = self.load_vector_and_tombstone_li(&node_li, ctx).await?;
        for node in node_li {
          let Some(data) = data_li.get(&node) else {
            continue;
          };
          if data.tombstone {
            continue;
          }
          let Some(vector) = data.vector.as_deref() else {
            continue;
          };
          if !usable_vector(Some(vector), config.dim) {
            continue;
          }
          let candidate = Candidate {
            dist: self.metric.distance(query, vector),
            id: node,
          };
          if best.len() < k {
            best.push(candidate);
          } else if let Some(worst) = best.peek()
            && candidate < *worst
          {
            best.pop();
            best.push(candidate);
          }
        }
      }
      if exhausted {
        break;
      }
      let Some(last) = pair_li.last().map(|(key, _)| key.clone()) else {
        break;
      };
      let next = next_key(&last);
      if next <= cursor {
        break;
      }
      cursor = next;
    }
    Ok(
      best
        .into_sorted_vec()
        .into_iter()
        .map(|candidate| (candidate.id, candidate.dist))
        .collect(),
    )
  }
}

/// Whether `node` at `level` beats the current entry candidate.
#[inline]
fn prefers_node(node: u64, level: usize, best: Option<(u64, usize)>) -> bool {
  match best {
    None => true,
    Some((best_id, best_level)) => level > best_level || (level == best_level && node < best_id),
  }
}

/// Whether one loaded vector can serve a graph of `dim` elements.
///
/// An unknown width (`dim == 0`) admits every vector; a known width rejects a
/// node left behind by a stale write, so entry selection never promotes a node
/// whose distance computation would silently truncate.
#[inline]
fn usable_vector(vector: Option<&[f32]>, dim: usize) -> bool {
  vector.is_some_and(|vector| dim == 0 || vector.len() == dim)
}
