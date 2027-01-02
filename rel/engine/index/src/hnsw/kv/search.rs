//! HNSW reads: greedy descent, layer search and the bounded fallback.

use core::cmp::Reverse;
use std::collections::BinaryHeap;

use anydb_base::TimeoutBudget;
use anydb_spi_kv::{KvStore, KvTxn};
use hlc_clock::HlcTs;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use ordkey::{next_key, prefix_end};

use super::{KvHnswQuery, NeighborRc, ReadCtx, SCAN_PAGE};
use crate::{
  error::{Error, Result},
  hnsw::{
    codec::{HnswConfig, KvHnsw, decode_node_tombstone},
    graph::level_of,
    metric::{
      CachedVector, Candidate, QueryVec, ord_distance, validate_vector, validate_vector_bytes,
    },
  },
};

/// Minimum bound on retained candidate adjacency lists in `search_layer_at`.
const SEARCH_KNOWN_MIN: usize = 256;
/// Maximum bound on retained candidate adjacency lists in `search_layer_at`.
const SEARCH_KNOWN_MAX: usize = 8_192;
/// Minimum bound on visited nodes in `search_layer_at`.
const SEARCH_VISIT_MIN: usize = 4_096;
/// Maximum bound on visited nodes in `search_layer_at`.
const SEARCH_VISIT_MAX: usize = 65_536;
/// Hard bound on pending delta entries scanned by one search query.
const PENDING_SCAN_CAP: usize = 65_536;

impl<B: KvStore> KvHnswQuery<B> {
  /// Searches at a fresh snapshot timestamp.
  pub async fn search(
    &self,
    query: &[f32],
    k: usize,
    ef_search: usize,
    budget: TimeoutBudget,
  ) -> Result<Vec<(u64, f64)>> {
    let deadline = budget.effective_deadline_checked()?;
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
    let mut ctx = ReadCtx::read(snapshot_ts, budget);
    let (config, state) = self.load_meta(&mut ctx).await?;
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
    if let Some(entry) = state.entry {
      let live = self
        .entry_live(Some(query), (entry, state.top_level), config, None, ctx)
        .await?;
      if let Some((entry, top_level)) = live {
        let mut cur = entry;
        let mut layer = top_level;
        let q = QueryVec::Slice(query);
        while layer > 0 {
          cur = self.greedy_at(q, cur, layer, ctx).await?;
          layer -= 1;
        }
        out = self.search_layer_at(q, cur, ef, 0, ctx).await?;
      }
    }
    let mut seen: HashSet<u64> = out.iter().map(|(id, _)| *id).collect();
    // Unflushed nodes live only in the pending-merge queue, so the bounded
    // paged scan is merged into the result to make fresh inserts searchable.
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
    query: QueryVec<'_>,
    start: u64,
    layer: usize,
    ctx: ReadCtx<'_>,
  ) -> Result<u64> {
    let mut current = start;
    let mut data_li = self.load_node_layer_li(layer, &[start], ctx).await?;
    let Some(data) = data_li.remove(&start) else {
      return Ok(start);
    };
    let Some(vector) = data.vector else {
      return Ok(start);
    };
    let mut current_dist = self.metric.distance_query(query, &vector)?;
    let Some(mut neighbor_li) = data.neighbor_li else {
      return Ok(current);
    };
    loop {
      if neighbor_li.is_empty() {
        return Ok(current);
      }
      let mut data_li = self.load_node_layer_li(layer, &neighbor_li, ctx).await?;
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
        let dist = self.metric.distance_query(query, vector)?;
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
      let Some(next_li) = data.neighbor_li else {
        return Ok(best);
      };
      current = best;
      current_dist = best_dist;
      neighbor_li = next_li;
    }
  }

  /// Beam search at one level with bounded visited and candidate-adjacency maps.
  pub(super) async fn search_layer_at(
    &self,
    query: QueryVec<'_>,
    entry: u64,
    ef: usize,
    layer: usize,
    ctx: ReadCtx<'_>,
  ) -> Result<Vec<(u64, f64)>> {
    let visit_cap = ef
      .saturating_mul(64)
      .clamp(SEARCH_VISIT_MIN, SEARCH_VISIT_MAX);
    let known_cap = ef
      .saturating_mul(4)
      .clamp(SEARCH_KNOWN_MIN, SEARCH_KNOWN_MAX);
    let mut visited = HashSet::with_capacity(ef.saturating_mul(4).min(visit_cap));
    let mut candidate_heap: BinaryHeap<Reverse<Candidate>> = BinaryHeap::new();
    let mut best_heap: BinaryHeap<Candidate> = BinaryHeap::new();
    let mut known: HashMap<u64, NeighborRc> =
      HashMap::with_capacity(ef.saturating_mul(2).min(known_cap));
    if let Some(data) = self
      .load_node_layer_li(layer, &[entry], ctx)
      .await?
      .remove(&entry)
      && let Some(vector) = &data.vector
    {
      let dist = self.metric.distance_query(query, vector)?;
      visited.insert(entry);
      candidate_heap.push(Reverse(Candidate { dist, id: entry }));
      if let Some(neighbors) = data.neighbor_li {
        known.insert(entry, neighbors);
      }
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
      let neighbor_li = match known.remove(&current.id) {
        Some(neighbor_li) => neighbor_li,
        None => {
          let mut loaded = self.load_node_layer_li(layer, &[current.id], ctx).await?;
          let Some(data) = loaded.remove(&current.id) else {
            continue;
          };
          let Some(neighbor_li) = data.neighbor_li else {
            continue;
          };
          neighbor_li
        }
      };
      let remaining_visit = visit_cap.saturating_sub(visited.len());
      if remaining_visit == 0 {
        continue;
      }
      let mut frontier = Vec::new();
      for &neighbor in neighbor_li.iter() {
        if frontier.len() >= remaining_visit {
          break;
        }
        if visited.insert(neighbor) {
          frontier.push(neighbor);
        }
      }
      if frontier.is_empty() {
        continue;
      }
      // One batched round trip fetches at most 2 keys per cold node (1 when
      // vector cache hits); only admitted candidates retain neighbor lists.
      let mut batch_data = self.load_node_layer_li(layer, &frontier, ctx).await?;
      for neighbor in frontier {
        let Some(data) = batch_data.remove(&neighbor) else {
          continue;
        };
        let Some(vector) = &data.vector else {
          continue;
        };
        let dist = self.metric.distance_query(query, vector)?;
        let worst = best_heap
          .peek()
          .map_or(f64::INFINITY, |item| ord_distance(item.dist));
        if best_heap.len() < ef || ord_distance(dist) <= worst {
          candidate_heap.push(Reverse(Candidate { dist, id: neighbor }));
          if let Some(neighbors) = data.neighbor_li
            && known.len() < known_cap
          {
            known.insert(neighbor, neighbors);
          }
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

  /// Resolves the live entry point, migrating a tombstoned entry to its
  /// nearest live neighbor.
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
    let Some(data) = self.load_node_li(top, &[entry], ctx).await?.remove(&entry) else {
      return self
        .entry_fallback_with_pending(config, known_pending, ctx)
        .await;
    };
    if !data.tombstone && usable_cached_vector(data.vector.as_ref(), config.dim) {
      return Ok(Some((entry, entry_level)));
    }
    let Some(layer_li) = data.layer_li else {
      return self
        .entry_fallback_with_pending(config, known_pending, ctx)
        .await;
    };
    let entry_ref = data.vector;
    let mut best: Option<(u64, usize, f64)> = None;
    for layer in (0..=top).rev() {
      let Some(neighbor_li) = layer_li.get(layer).filter(|list| !list.is_empty()) else {
        continue;
      };
      let data_li = self.load_node_layer_li(layer, neighbor_li, ctx).await?;
      for neighbor in neighbor_li.iter() {
        let Some(data) = data_li.get(neighbor) else {
          continue;
        };
        if data.tombstone {
          continue;
        }
        let Some(vector) = data
          .vector
          .as_ref()
          .filter(|vector| usable_cached_vector(Some(vector), config.dim))
        else {
          continue;
        };
        let level = level_of(*neighbor, config.m, config.max_level);
        let dist = match reference {
          Some(reference) => self.metric.distance_cached(reference, vector)?,
          None => match &entry_ref {
            Some(entry_vec) => self.metric.distance_cached_pair(entry_vec, vector)?,
            None => 0.0,
          },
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
      return self
        .entry_fallback_with_pending(config, known_pending, ctx)
        .await;
    }
    Ok(best.map(|(neighbor, level, _)| (neighbor, level)))
  }

  /// Recovers a live entry by paging over the single merged adjacency prefix.
  ///
  /// When the caller already holds the pending node set (during `merge`), the
  /// set is reused directly; search callers pass `None` and check `delta_key`
  /// only for pruned candidates.
  pub(super) async fn entry_fallback(
    &self,
    config: HnswConfig,
    pending_set: &HashSet<u64>,
    ctx: ReadCtx<'_>,
  ) -> Result<Option<(u64, usize)>> {
    self
      .entry_fallback_with_pending(config, Some(pending_set), ctx)
      .await
  }

  /// Recovers a live entry by paging over `adjacency_prefix`, pruning
  /// candidates by pure `level_of` before issuing any vector or delta reads.
  async fn entry_fallback_with_pending(
    &self,
    config: HnswConfig,
    known_pending: Option<&HashSet<u64>>,
    ctx: ReadCtx<'_>,
  ) -> Result<Option<(u64, usize)>> {
    let mut best = FallbackBest::default();
    let prefix = self.adjacency_prefix();
    let end =
      prefix_end(&prefix).ok_or(Error::CorruptEntry("adjacency prefix has no upper bound"))?;
    let mut cursor = prefix.clone();
    loop {
      let pair_li = self
        .scan_page(cursor.clone(), end.clone(), SCAN_PAGE, ctx)
        .await?;
      let exhausted = pair_li.len() < SCAN_PAGE as usize;
      if !pair_li.is_empty() {
        let mut merged_cand_li: Vec<(u64, usize)> = Vec::new();
        let mut pending_cand_li: Vec<(u64, usize)> = Vec::new();
        let mut unknown_cand_li: Vec<(u64, usize)> = Vec::new();
        for (key, val) in &pair_li {
          let node = KvHnsw::node_of(&prefix, key)?;
          if decode_node_tombstone(val)? {
            continue;
          }
          let node_level = level_of(node, config.m, config.max_level);
          match known_pending {
            Some(pending_set) => {
              if pending_set.contains(&node) {
                if best.merged.is_none() && prefers_node(node, node_level, best.pending) {
                  pending_cand_li.push((node, node_level));
                }
              } else if prefers_node(node, node_level, best.merged) {
                merged_cand_li.push((node, node_level));
              }
            }
            None => {
              if best.merged.is_none() || prefers_node(node, node_level, best.merged) {
                unknown_cand_li.push((node, node_level));
              }
            }
          }
        }
        if known_pending.is_some() {
          self
            .resolve_known_page_candidates(
              config,
              &mut merged_cand_li,
              &mut pending_cand_li,
              &mut best,
              ctx,
            )
            .await?;
        } else if !unknown_cand_li.is_empty() {
          self
            .resolve_unknown_page_candidates(config, &mut unknown_cand_li, &mut best, ctx)
            .await?;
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
    Ok(best.merged.or(best.pending))
  }

  /// Verifies sorted `merged` and (only when `best.merged` is still `None`)
  /// `pending` candidates in descending preference chunks.
  async fn resolve_known_page_candidates(
    &self,
    config: HnswConfig,
    merged_cand_li: &mut [(u64, usize)],
    pending_cand_li: &mut [(u64, usize)],
    best: &mut FallbackBest,
    ctx: ReadCtx<'_>,
  ) -> Result<()> {
    merged_cand_li.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    if let Some(hit) = self
      .first_usable_candidate(config, merged_cand_li, best.merged, ctx)
      .await?
    {
      best.merged = Some(hit);
    }
    if best.merged.is_some() || pending_cand_li.is_empty() {
      return Ok(());
    }
    pending_cand_li.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    if let Some(hit) = self
      .first_usable_candidate(config, pending_cand_li, best.pending, ctx)
      .await?
    {
      best.pending = Some(hit);
    }
    Ok(())
  }

  /// Probes sorted candidates whose pending status is unknown, checking
  /// `delta_key` first in descending preference chunks so `pending` vectors
  /// are never fetched once `best.merged` is non-empty.
  async fn resolve_unknown_page_candidates(
    &self,
    config: HnswConfig,
    cand_li: &mut [(u64, usize)],
    best: &mut FallbackBest,
    ctx: ReadCtx<'_>,
  ) -> Result<()> {
    cand_li.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    let mut pos = 0_usize;
    let mut chunk_cap = 1_usize;
    while pos < cand_li.len() {
      if best.merged.is_some() && !prefers_node(cand_li[pos].0, cand_li[pos].1, best.merged) {
        break;
      }
      let end = pos.saturating_add(chunk_cap).min(cand_li.len());
      let slice = if let Some(floor) = best.merged {
        let valid_end = cand_li[pos..end]
          .iter()
          .position(|&(node, level)| !prefers_node(node, level, Some(floor)))
          .map_or(end, |off| pos + off);
        &cand_li[pos..valid_end]
      } else {
        &cand_li[pos..end]
      };
      if slice.is_empty() {
        break;
      }
      let delta_keys: Vec<Vec<u8>> = slice
        .iter()
        .map(|&(node, _)| self.delta_key(node))
        .collect();
      let delta_vals = self
        .batch_get_at(&delta_keys, Some(ctx.ts), ctx.budget)
        .await?;
      let mut merged_slice = Vec::new();
      let mut pending_slice = Vec::new();
      for (&(node, level), delta_raw) in slice.iter().zip(delta_vals) {
        if delta_raw.is_none() {
          if prefers_node(node, level, best.merged) {
            merged_slice.push((node, level));
          }
        } else if best.merged.is_none() && prefers_node(node, level, best.pending) {
          pending_slice.push((node, level));
        }
      }
      if !merged_slice.is_empty()
        && let Some(hit) = self
          .first_usable_in_batch(config, &merged_slice, ctx)
          .await?
      {
        best.merged = Some(hit);
        break;
      }
      if best.merged.is_none()
        && !pending_slice.is_empty()
        && let Some(hit) = self
          .first_usable_in_batch(config, &pending_slice, ctx)
          .await?
      {
        best.pending = Some(hit);
      }
      pos = end;
      chunk_cap = chunk_cap.saturating_mul(4).min(64);
    }
    Ok(())
  }

  /// Finds the first candidate in descending `cand_li` strictly preferred over
  /// `floor` that has a valid usable vector, using growing batch chunks.
  async fn first_usable_candidate(
    &self,
    config: HnswConfig,
    cand_li: &[(u64, usize)],
    floor: Option<(u64, usize)>,
    ctx: ReadCtx<'_>,
  ) -> Result<Option<(u64, usize)>> {
    let mut pos = 0_usize;
    let mut chunk_cap = 1_usize;
    while pos < cand_li.len() {
      if !prefers_node(cand_li[pos].0, cand_li[pos].1, floor) {
        break;
      }
      let end = pos.saturating_add(chunk_cap).min(cand_li.len());
      let slice = if let Some(best) = floor {
        let valid_end = cand_li[pos..end]
          .iter()
          .position(|&(node, level)| !prefers_node(node, level, Some(best)))
          .map_or(end, |off| pos + off);
        &cand_li[pos..valid_end]
      } else {
        &cand_li[pos..end]
      };
      if slice.is_empty() {
        break;
      }
      if let Some(hit) = self.first_usable_in_batch(config, slice, ctx).await? {
        return Ok(Some(hit));
      }
      pos = end;
      chunk_cap = chunk_cap.saturating_mul(4).min(64);
    }
    Ok(None)
  }

  /// Fetches vector bytes for `slice` in one batch and returns the first
  /// candidate whose payload validates and matches `config.dim`.
  async fn first_usable_in_batch(
    &self,
    config: HnswConfig,
    slice: &[(u64, usize)],
    ctx: ReadCtx<'_>,
  ) -> Result<Option<(u64, usize)>> {
    let key_li: Vec<Vec<u8>> = slice
      .iter()
      .map(|&(node, _)| self.vector_key(node))
      .collect();
    let value_li = self.batch_get_at(&key_li, Some(ctx.ts), ctx.budget).await?;
    for (&(node, level), vector_raw) in slice.iter().zip(value_li) {
      let Some(raw) = vector_raw else {
        continue;
      };
      validate_vector_bytes(&raw)?;
      if usable_vector_bytes(&raw, config.dim) {
        return Ok(Some((node, level)));
      }
    }
    Ok(None)
  }

  /// Scans live vectors still queued for merge and keeps the `k` closest,
  /// bounded by [`PENDING_SCAN_CAP`] entries.
  async fn pending_live_at(
    &self,
    query: &[f32],
    k: usize,
    config: HnswConfig,
    ctx: ReadCtx<'_>,
  ) -> Result<Vec<(u64, f64)>> {
    let prefix = self.delta_prefix();
    let end = prefix_end(&prefix).ok_or(Error::CorruptEntry("delta prefix has no upper bound"))?;
    let mut cursor = prefix.clone();
    let mut best: BinaryHeap<Candidate> = BinaryHeap::with_capacity(k.saturating_add(1));
    let mut scanned_n = 0_usize;
    while scanned_n < PENDING_SCAN_CAP {
      let page_usize = PENDING_SCAN_CAP
        .saturating_sub(scanned_n)
        .min(SCAN_PAGE as usize);
      let page = u32::try_from(page_usize).map_err(|_| Error::IdOverflow)?;
      let pair_li = self
        .scan_page(cursor.clone(), end.clone(), page, ctx)
        .await?;
      let exhausted = pair_li.len() < page_usize;
      scanned_n = scanned_n.saturating_add(pair_li.len());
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
          let Some(vector) = data.vector.as_ref() else {
            continue;
          };
          if !usable_cached_vector(Some(vector), config.dim) {
            continue;
          }
          let candidate = Candidate {
            dist: self.metric.distance_cached(query, vector)?,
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
      if exhausted || scanned_n >= PENDING_SCAN_CAP {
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

/// Best `(node, level)` entry candidates tracked across `entry_fallback` pages.
#[derive(Default)]
struct FallbackBest {
  merged: Option<(u64, usize)>,
  pending: Option<(u64, usize)>,
}

/// Whether `node` at `level` beats the current entry candidate.
#[inline]
fn prefers_node(node: u64, level: usize, best: Option<(u64, usize)>) -> bool {
  match best {
    None => true,
    Some((best_id, best_level)) => level > best_level || (level == best_level && node < best_id),
  }
}

/// Whether one cached vector can serve a graph of `dim` elements.
#[inline]
fn usable_cached_vector(vector: Option<&CachedVector>, dim: usize) -> bool {
  vector.is_some_and(|vector| dim == 0 || vector.dim() == dim)
}

/// Whether raw little-endian vector bytes can serve a graph of `dim` elements.
#[inline]
fn usable_vector_bytes(raw: &[u8], dim: usize) -> bool {
  !raw.is_empty() && raw.len().is_multiple_of(4) && (dim == 0 || raw.len() / 4 == dim)
}
