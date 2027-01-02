use std::slice::from_ref;

use anydb_base::hlc_to_tso_u64;

use super::*;
use crate::hnsw::{
  codec::{MAX_DELETE_LOG_ENTRIES, decode_delete_log, encode_delete_log},
  kv::ReadCtx,
};

/// Staged back-edge update for one neighbor at one layer.
struct BackEdge {
  layer: usize,
  neighbor: u64,
  list: Vec<u64>,
  seed: Option<Vec<Vec<u64>>>,
}

/// Neighbor list awaiting degree pruning during a merge.
struct PendingNeighbor {
  neighbor: u64,
  list: Vec<u64>,
  vector: Option<CachedVector>,
  seed: Option<Vec<Vec<u64>>>,
}

/// Staged merge outcome or empty queue drain signal.
enum DeltaStage {
  Empty { drained: bool },
  Ready(MergeStaged),
}

/// Staged merge result prepared inside one open transaction.
struct MergeStaged {
  mutation_li: Vec<CatalogMutation>,
  cleanup_li: Vec<u64>,
  pending_li: Vec<u64>,
  retain_set: HashSet<u64>,
  drained: bool,
  next_epoch: u64,
  prev_delete_epoch: u64,
  next_delete_epoch: u64,
  processed_n: usize,
}

/// Scanned batch of queued delta nodes awaiting graph merge.
struct DeltaBatch {
  delta_prefix: Vec<u8>,
  delta_raw_li: Vec<(Vec<u8>, Vec<u8>)>,
  pending_li: Vec<u64>,
  pending_set: HashSet<u64>,
  drained: bool,
}

/// In-memory graph overlay and cleanup sets built from one delta batch.
struct DeltaOverlay {
  overlay: AdjMap,
  current: Option<(u64, usize)>,
  cleanup_li: Vec<u64>,
  retain_set: HashSet<u64>,
}

/// Configuration and persisted graph state observed at merge start.
struct FlushMeta {
  config: HnswConfig,
  config_missing: bool,
  state: HnswState,
}

impl<B: KvStore> KvHnswIndex<B> {
  /// Drains up to `limit` queued nodes and merges them into the graph.
  pub async fn flush_delta(&mut self, limit: usize, budget: TimeoutBudget) -> Result<usize> {
    if limit == 0 {
      return Ok(0);
    }
    let mut attempt = 0_u32;
    loop {
      match self.flush_delta_once(limit, budget).await {
        Ok(processed) => return Ok(processed),
        Err(err) if is_conflict(&err) && attempt + 1 < WRITE_RETRY_MAX => {
          wait_retry(attempt, budget).await?;
          attempt = attempt.saturating_add(1);
        }
        Err(err) => return Err(err),
      }
    }
  }

  /// Runs one merge attempt that re-reads the whole batch after a conflict.
  async fn flush_delta_once(&mut self, limit: usize, budget: TimeoutBudget) -> Result<usize> {
    self.clear_observed();
    let deadline = budget.effective_deadline_checked()?;
    let txn = self.backend.begin(deadline).await?;
    let start_ts = txn.start_ts();
    let staged = match self.stage_flush_delta(limit, start_ts, budget).await {
      Ok(DeltaStage::Ready(staged)) => staged,
      Ok(DeltaStage::Empty { drained }) => {
        let _ = txn.rollback().await;
        if drained {
          self.pending.clear();
        }
        return Ok(0);
      }
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    if staged.mutation_li.is_empty() {
      let _ = txn.rollback().await;
      self.reconcile_pending(&staged.pending_li, &staged.retain_set, staged.drained);
      return Ok(staged.processed_n);
    }
    self.commit_txn_at(txn, staged.mutation_li, budget).await?;
    if staged.next_epoch > self.epoch.get() {
      self.vector_cache.clear();
    }
    self.epoch.set(staged.next_epoch);

    for node in &staged.cleanup_li {
      self.vector_cache.remove(node);
    }
    if self.vector_cache.is_empty() || staged.prev_delete_epoch <= self.delete_epoch.get() {
      self.delete_epoch.set(staged.next_delete_epoch);
    }
    self.reconcile_pending(&staged.pending_li, &staged.retain_set, staged.drained);
    Ok(staged.processed_n)
  }

  /// Reads the delta queue and prepares all graph mutations at `start_ts`.
  async fn stage_flush_delta(
    &self,
    limit: usize,
    start_ts: HlcTs,
    budget: TimeoutBudget,
  ) -> Result<DeltaStage> {
    // A merge must observe the snapshot exactly, so it bypasses the warm
    // read-through caches instead of clearing them for every unrelated node.
    let mut ctx = ReadCtx {
      ts: start_ts,
      budget,
      overlay: None,
      refresh: true,
      cache_epoch: None,
      observed: Some(&self.observed_byte),
    };
    let (batch, drained) = self.load_flush_delta_batch(limit, ctx).await?;
    let Some(batch) = batch else {
      return Ok(DeltaStage::Empty { drained });
    };
    let (config_row, state) = self.load_meta(&mut ctx).await?;
    let pending_data = self.load_pending_node_li(0, &batch.pending_li, ctx).await?;
    let (config_missing, config) = self.resolve_flush_config(config_row, &pending_data);
    let overlay_res = self
      .apply_delta_overlay(&batch, pending_data, config, state, ctx)
      .await?;
    let staged = self
      .build_flush_mutations(
        &batch,
        overlay_res,
        FlushMeta {
          config,
          config_missing,
          state,
        },
        ctx,
      )
      .await?;
    Ok(DeltaStage::Ready(staged))
  }

  /// Scans up to `limit` queued delta entries and reports whether the queue drained.
  async fn load_flush_delta_batch(
    &self,
    limit: usize,
    ctx: ReadCtx<'_>,
  ) -> Result<(Option<DeltaBatch>, bool)> {
    let scan_limit = limit.min(u32::MAX as usize) as u32;
    let delta_prefix = self.delta_prefix();
    let delta_raw_li = self.scan_prefix(&delta_prefix, scan_limit, ctx).await?;
    let drained =
      delta_raw_li.len() < usize::try_from(scan_limit).map_err(|_| Error::IdOverflow)?;
    let mut pending_li = Vec::with_capacity(delta_raw_li.len());
    let mut pending_set = HashSet::with_capacity(delta_raw_li.len());
    for (key, _) in &delta_raw_li {
      let node = KvHnsw::node_of(&delta_prefix, key)?;
      if pending_set.insert(node) {
        pending_li.push(node);
      }
    }
    if pending_li.is_empty() {
      return Ok((None, drained));
    }
    Ok((
      Some(DeltaBatch {
        delta_prefix,
        delta_raw_li,
        pending_li,
        pending_set,
        drained,
      }),
      drained,
    ))
  }

  /// Resolves persisted or inferred HNSW config for the delta batch.
  fn resolve_flush_config(
    &self,
    config_row: Option<HnswConfig>,
    pending_data: &HashMap<u64, NodeData>,
  ) -> (bool, HnswConfig) {
    let config_missing = config_row.is_none();
    let config = match config_row {
      Some(config) => config,
      None => {
        let dim = pending_data
          .values()
          .find_map(|data| {
            if data.tombstone {
              None
            } else {
              data.vector.as_ref().map(CachedVector::dim)
            }
          })
          .unwrap_or(0);
        self.config_of(dim)
      }
    };
    (config_missing, config)
  }

  /// Builds the staged adjacency overlay and tombstone cleanup lists.
  async fn apply_delta_overlay(
    &self,
    batch: &DeltaBatch,
    mut pending_data: HashMap<u64, NodeData>,
    config: HnswConfig,
    state: HnswState,
    ctx: ReadCtx<'_>,
  ) -> Result<DeltaOverlay> {
    let mut overlay: AdjMap = HashMap::new();
    let mut current = match state.entry {
      Some(entry) => {
        self
          .entry_live(
            None,
            (entry, state.top_level),
            config,
            Some(&batch.pending_set),
            ReadCtx {
              overlay: Some(&overlay),
              ..ctx
            },
          )
          .await?
      }
      None => None,
    };
    let mut cleanup_li: Vec<u64> = Vec::new();
    let mut retain_set: HashSet<u64> = HashSet::new();
    for node in &batch.pending_li {
      let Some(data) = pending_data.remove(node) else {
        continue;
      };
      if data.tombstone {
        if current.map(|(entry, _)| entry) == Some(*node) {
          current = self
            .entry_live(
              None,
              (*node, current.map_or(0, |(_, top)| top)),
              config,
              Some(&batch.pending_set),
              ReadCtx {
                overlay: Some(&overlay),
                ..ctx
              },
            )
            .await?;
        }
        cleanup_li.push(*node);
        continue;
      }
      let Some(vector) = data.vector else {
        retain_set.insert(*node);
        continue;
      };
      let level = level_of(*node, config.m, config.max_level);
      if config.dim != 0 && vector.dim() != config.dim {
        cleanup_li.push(*node);
        continue;
      }
      match current {
        Some((entry, top_level)) => {
          current = Some(
            self
              .merge_node(
                InsertTarget {
                  node: *node,
                  vector: &vector,
                  level,
                  existing_layers: data.layer_li.as_deref(),
                },
                (entry, top_level),
                config,
                &mut overlay,
                ctx,
              )
              .await?,
          );
        }
        None => {
          let layer_li = seed_layers(data.layer_li.as_deref(), level);
          overlay.insert(*node, NodeAdj { layer_li });
          current = Some((*node, level));
        }
      }
    }
    let cleanup_set: HashSet<u64> = cleanup_li.iter().copied().collect();
    overlay.retain(|node, _| !cleanup_set.contains(node));
    for adj in overlay.values_mut() {
      for list in &mut adj.layer_li {
        list.retain(|id| !cleanup_set.contains(id));
      }
    }
    Ok(DeltaOverlay {
      overlay,
      current,
      cleanup_li,
      retain_set,
    })
  }

  /// Materializes KV mutations, delete-log updates, and next graph state.
  async fn build_flush_mutations(
    &self,
    batch: &DeltaBatch,
    overlay_res: DeltaOverlay,
    meta: FlushMeta,
    ctx: ReadCtx<'_>,
  ) -> Result<MergeStaged> {
    let DeltaBatch {
      delta_prefix,
      delta_raw_li,
      pending_li,
      pending_set,
      drained,
    } = batch;
    let DeltaOverlay {
      overlay,
      current,
      cleanup_li,
      retain_set,
    } = overlay_res;
    let FlushMeta {
      config,
      config_missing,
      state,
    } = meta;
    let mut mutation_li =
      Vec::with_capacity(overlay.len() + cleanup_li.len() * 2 + delta_raw_li.len() + 2);
    for (node, adj) in &overlay {
      let refs: Vec<&[u64]> = adj.layer_li.iter().map(Vec::as_slice).collect();
      let encoded = encode_node_layers(false, &refs)?;
      mutation_li.push(CatalogMutation::put(&self.adjacency_key(*node), &encoded));
    }
    let unbind_li = self
      .unbind_mapping_li(&cleanup_li, ctx.ts, ctx.budget)
      .await?;
    mutation_li.extend(unbind_li);
    for node in &cleanup_li {
      mutation_li.push(CatalogMutation::delete(&self.vector_key(*node)));
      mutation_li.push(CatalogMutation::delete(&self.adjacency_key(*node)));
    }
    for (key, _) in delta_raw_li {
      let node = KvHnsw::node_of(delta_prefix, key)?;
      if !retain_set.contains(&node) {
        mutation_li.push(CatalogMutation::delete(key));
      }
    }
    if config_missing && config.dim != 0 {
      mutation_li.push(
        CatalogMutation::put(&self.meta_key(), &config.encode()?).with_cond(WriteCond::IfAbsent),
      );
    }
    let next_entry = match current {
      Some(entry) => Some(entry),
      None => self.entry_fallback(config, pending_set, ctx).await?,
    };
    let (delete_ts, next_graph_epoch) = self
      .stage_delete_log_update(&state, &cleanup_li, ctx, &mut mutation_li)
      .await?;
    // Normal merges preserve `graph_epoch` so unrelated warm vector caches stay
    // hot; bounded change-log entries drive targeted eviction, and only
    // overflow rotates `graph_epoch`.
    let next_state = HnswState {
      entry: next_entry.map(|(entry, _)| entry),
      top_level: next_entry.map_or(0, |(_, top)| top),
      delete_epoch: delete_ts,
      graph_epoch: next_graph_epoch,
      delta_empty: *drained && retain_set.is_empty(),
    };
    if next_state != state {
      mutation_li.push(CatalogMutation::put(
        &self.state_key(),
        &next_state.encode()?,
      ));
    }
    let processed_n = pending_li.len().saturating_sub(retain_set.len());
    Ok(MergeStaged {
      mutation_li,
      cleanup_li,
      pending_li: pending_li.clone(),
      retain_set,
      drained: *drained,
      next_epoch: next_state.graph_epoch,
      prev_delete_epoch: state.delete_epoch,
      next_delete_epoch: next_state.delete_epoch,
      processed_n,
    })
  }

  /// Appends tombstone cleanup entries into the bounded delete log and returns
  /// `(next_delete_epoch, next_graph_epoch)`.
  async fn stage_delete_log_update(
    &self,
    state: &HnswState,
    cleanup_li: &[u64],
    ctx: ReadCtx<'_>,
    mutation_li: &mut Vec<CatalogMutation>,
  ) -> Result<(u64, u64)> {
    if cleanup_li.is_empty() {
      return Ok((state.delete_epoch, state.graph_epoch));
    }
    let ts =
      hlc_to_tso_u64(ctx.ts).map_err(|err| Error::Catalog(anydb_catalog::Error::Wire(err)))?;
    let delete_ts = state.delete_epoch.saturating_add(1).max(ts);
    let delete_log_key = self.delete_log_key();
    let raw = self
      .batch_get_at(from_ref(&delete_log_key), Some(ctx.ts), ctx.budget)
      .await?
      .into_iter()
      .next()
      .flatten();
    let mut delete_log = match raw {
      Some(bytes) => decode_delete_log(&bytes)?,
      None => Vec::new(),
    };
    let overflow = update_delete_log(&mut delete_log, cleanup_li, delete_ts);
    mutation_li.push(CatalogMutation::put(
      &delete_log_key,
      &encode_delete_log(&delete_log)?,
    ));
    let next_graph_epoch = if overflow {
      state.graph_epoch.saturating_add(1)
    } else {
      state.graph_epoch
    };
    Ok((delete_ts, next_graph_epoch))
  }

  /// Aligns the local queue view with the persisted prefix just observed.
  fn reconcile_pending(&mut self, scanned_li: &[u64], retain_set: &HashSet<u64>, drained: bool) {
    if drained {
      self.pending.clone_from(retain_set);
      return;
    }
    let scanned_set: HashSet<u64> = scanned_li.iter().copied().collect();
    self.pending.retain(|node| !scanned_set.contains(node));
    self.pending.extend(retain_set.iter().copied());
  }

  /// Merges one live pending node into the persisted graph.
  async fn merge_node(
    &self,
    target: InsertTarget<'_>,
    entry: (u64, usize),
    config: HnswConfig,
    overlay: &mut AdjMap,
    ctx: ReadCtx<'_>,
  ) -> Result<(u64, usize)> {
    let InsertTarget {
      node,
      vector,
      level,
      existing_layers,
    } = target;
    let (entry, top_level) = entry;
    let merge_ctx = ReadCtx {
      ts: ctx.ts,
      budget: ctx.budget,
      overlay: Some(overlay),
      refresh: ctx.refresh,
      cache_epoch: ctx.cache_epoch,
      observed: ctx.observed,
    };
    let selected_li = self
      .select_merge_neighbors(node, vector, level, (entry, top_level), config, merge_ctx)
      .await?;

    // Seed all layers for `node` first while keeping any higher layers already
    // present from an earlier write, then replace `0..=level` with `selected_li`.
    let mut node_layers = seed_layers(existing_layers, level);
    let mut back_edges: Vec<BackEdge> = Vec::new();
    for (layer, node_slot) in node_layers.iter_mut().enumerate().take(level + 1) {
      let selected = selected_li
        .iter()
        .find_map(|(selected_layer, list)| (*selected_layer == layer).then(|| list.clone()))
        .unwrap_or_default();
      *node_slot = selected.clone();
      if !selected.is_empty() {
        self
          .collect_back_edges_at_layer(node, layer, config.m, &selected, merge_ctx, &mut back_edges)
          .await?;
      }
    }
    apply_merge_overlay(overlay, node, node_layers, back_edges);
    if level > top_level {
      Ok((node, level))
    } else {
      Ok((entry, top_level))
    }
  }

  /// Searches top-down from `entry` and collects nearest neighbor IDs per layer.
  async fn select_merge_neighbors(
    &self,
    node: u64,
    vector: &CachedVector,
    level: usize,
    entry: (u64, usize),
    config: HnswConfig,
    merge_ctx: ReadCtx<'_>,
  ) -> Result<Vec<(usize, Vec<u64>)>> {
    let (entry_id, top_level) = entry;
    let query = QueryVec::Cached(vector);
    let mut best = entry_id;
    let mut layer = top_level;
    while layer > level {
      best = self.greedy_at(query, best, layer, merge_ctx).await?;
      layer -= 1;
    }
    let mut selected_li: Vec<(usize, Vec<u64>)> = Vec::with_capacity(level + 1);
    let mut layer = level.min(top_level);
    loop {
      let candidate_li = self
        .search_layer_at(query, best, config.ef_construction, layer, merge_ctx)
        .await?;
      let selected: Vec<u64> = candidate_li
        .iter()
        .filter_map(|(id, _)| (*id != node).then_some(*id))
        .take(degree_of(config.m, layer))
        .collect();
      if let Some((best_id, _)) = candidate_li.first() {
        best = *best_id;
      }
      selected_li.push((layer, selected));
      if layer == 0 {
        break;
      }
      layer -= 1;
    }
    Ok(selected_li)
  }

  /// Loads neighbor lists at `layer`, inserts reverse links to `node`, and
  /// prunes overflowing neighbor lists back within `degree_of(m, layer)`.
  async fn collect_back_edges_at_layer(
    &self,
    node: u64,
    layer: usize,
    m: usize,
    selected: &[u64],
    merge_ctx: ReadCtx<'_>,
    back_edges: &mut Vec<BackEdge>,
  ) -> Result<()> {
    let overlay_ref = merge_ctx.overlay;
    let data_li = self.load_node_li(layer, selected, merge_ctx).await?;
    let mut pending: Vec<PendingNeighbor> = Vec::with_capacity(selected.len());
    for neighbor in selected {
      let Some(data) = data_li.get(neighbor) else {
        continue;
      };
      if data.tombstone {
        continue;
      }
      let mut list = data
        .neighbor_li
        .as_deref()
        .map(<[u64]>::to_vec)
        .unwrap_or_default();
      if !list.contains(&node) {
        list.push(node);
      }
      let seed = (!overlay_ref.is_some_and(|map| map.contains_key(neighbor)))
        .then(|| seed_layers(data.layer_li.as_deref(), layer));
      pending.push(PendingNeighbor {
        neighbor: *neighbor,
        list,
        vector: data.vector.clone(),
        seed,
      });
    }
    let degree = degree_of(m, layer);
    let mut prune_id_li: Vec<u64> = Vec::new();
    for item in &pending {
      if item.list.len() > degree {
        prune_id_li.extend(item.list.iter().copied());
      }
    }
    let prune_data: HashMap<u64, NodeData> = if prune_id_li.is_empty() {
      HashMap::new()
    } else {
      self.load_node_li(layer, &prune_id_li, merge_ctx).await?
    };
    for item in pending {
      let list = self.prune_list(item.vector.as_ref(), item.list, degree, &prune_data)?;
      back_edges.push(BackEdge {
        layer,
        neighbor: item.neighbor,
        list,
        seed: item.seed,
      });
    }
    Ok(())
  }

  /// Keeps only the nearest live neighbors of one node at one level.
  fn prune_list(
    &self,
    node_vector: Option<&CachedVector>,
    mut list: Vec<u64>,
    degree: usize,
    data_li: &HashMap<u64, NodeData>,
  ) -> Result<Vec<u64>> {
    if list.len() <= degree {
      return Ok(list);
    }
    let Some(node_vector) = node_vector else {
      return Ok(list);
    };
    let mut scored: Vec<(u64, f64)> = Vec::with_capacity(list.len());
    for neighbor in list.drain(..) {
      let Some(data) = data_li.get(&neighbor) else {
        continue;
      };
      if data.tombstone {
        continue;
      }
      let Some(vector) = data.vector.as_ref() else {
        continue;
      };
      let dist = self.metric.distance_cached_pair(node_vector, vector)?;
      scored.push((neighbor, dist));
    }
    scored.sort_by(|left, right| {
      ord_distance(left.1)
        .total_cmp(&ord_distance(right.1))
        .then_with(|| left.0.cmp(&right.0))
    });
    scored.truncate(degree);
    Ok(scored.into_iter().map(|(neighbor, _)| neighbor).collect())
  }
}

/// Applies the merged node layers and pruned back-edges into `overlay`.
fn apply_merge_overlay(
  overlay: &mut AdjMap,
  node: u64,
  node_layers: Vec<Vec<u64>>,
  back_edges: Vec<BackEdge>,
) {
  if let Some(existing_overlay) = overlay.get_mut(&node) {
    if existing_overlay.layer_li.len() < node_layers.len() {
      existing_overlay
        .layer_li
        .resize(node_layers.len(), Vec::new());
    }
    for (layer_idx, list) in node_layers.into_iter().enumerate() {
      existing_overlay.layer_li[layer_idx] = list;
    }
  } else {
    overlay.insert(
      node,
      NodeAdj {
        layer_li: node_layers,
      },
    );
  }
  for edge in back_edges {
    let entry_adj = overlay.entry(edge.neighbor).or_insert_with(|| NodeAdj {
      layer_li: edge.seed.unwrap_or_default(),
    });
    if entry_adj.layer_li.len() <= edge.layer {
      entry_adj.layer_li.resize(edge.layer + 1, Vec::new());
    }
    entry_adj.layer_li[edge.layer] = edge.list;
  }
}

/// Builds a mutable `layer_li` seeded from `existing` with at least `min_level + 1` layers.
fn seed_layers(existing: Option<&[NeighborRc]>, min_level: usize) -> Vec<Vec<u64>> {
  let target_len = existing.map_or(0, <[NeighborRc]>::len).max(min_level + 1);
  let mut out = vec![Vec::new(); target_len];
  if let Some(existing) = existing {
    for (idx, list) in existing.iter().enumerate() {
      out[idx] = list.to_vec();
    }
  }
  out
}

/// Appends changed nodes at `change_ts` into `log` while bounding its length
/// to [`MAX_DELETE_LOG_ENTRIES`]. Returns `true` when older entries were trimmed.
pub(super) fn update_delete_log(
  log: &mut Vec<(u64, u64)>,
  changed_li: &[u64],
  change_ts: u64,
) -> bool {
  let changed_set: HashSet<u64> = changed_li.iter().copied().collect();
  log.retain(|(_, node)| !changed_set.contains(node));
  for &node in changed_li {
    log.push((change_ts, node));
  }
  if log.len() <= MAX_DELETE_LOG_ENTRIES {
    return false;
  }
  log.sort_by(|left, right| left.0.cmp(&right.0).then_with(|| left.1.cmp(&right.1)));
  let drop_n = log.len() - MAX_DELETE_LOG_ENTRIES;
  log.drain(..drop_n);
  true
}
