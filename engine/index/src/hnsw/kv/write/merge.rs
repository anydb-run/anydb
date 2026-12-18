use super::*;

impl<B: KvClient> KvHnswIndex<B> {
  /// Drains up to `limit` queued nodes and merges them into the TiKV graph.
  ///
  /// The merge reads only the rows it touches at one snapshot timestamp and
  /// commits adjacency, state and queue deletions in one transaction, so a
  /// crash never leaves a half-linked level and a large graph is never loaded
  /// into memory at once.
  pub async fn flush_delta(&mut self, limit: usize, budget: TimeoutBudget) -> Result<usize> {
    let start_ts = self.backend.tso().await?;
    // A merge must observe the snapshot exactly, so it bypasses the warm
    // read-through caches instead of clearing them for every unrelated node.
    let ctx = ReadCtx {
      ts: start_ts,
      budget,
      overlay: None,
      refresh: true,
    };
    // A limit wider than the wire field means "drain the queue"; clamping is
    // exact because the scan stops at the queue end long before `u32::MAX`.
    let scan_limit = u32::try_from(limit).unwrap_or(u32::MAX);
    let delta_prefix = self.delta_prefix();
    let delta_raw_li = self.scan_prefix(&delta_prefix, scan_limit, ctx).await?;
    // A short scan means the whole queue was observed, so any locally
    // remembered node missing from it was already merged by another writer.
    let drained = delta_raw_li.len() < usize::try_from(scan_limit).unwrap_or(usize::MAX);
    let mut pending_li = Vec::with_capacity(delta_raw_li.len());
    let mut pending_set = HashSet::with_capacity(delta_raw_li.len());
    for (key, _) in &delta_raw_li {
      let node = KvHnsw::node_of(&delta_prefix, key)?;
      if pending_set.insert(node) {
        pending_li.push(node);
      }
    }
    if pending_li.is_empty() {
      // The persisted queue is authoritative: a drained prefix means every
      // locally remembered enqueue was merged, possibly by another writer.
      if drained {
        self.pending.clear();
      }
      return Ok(0);
    }

    let (config_row, state) = self.load_meta(ctx).await?;
    let mut pending_data = self.load_node_li(0, &pending_li, ctx).await?;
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
              data.vector.as_deref().map(<[f32]>::len)
            }
          })
          .unwrap_or(0);
        self.config_of(dim)
      }
    };

    // Adjacency rows this merge has already staged. The entry migration reads
    // through it, so an entry promoted by this same batch is visible instead of
    // being decided from the snapshot alone.
    let mut overlay: AdjMap = HashMap::new();
    let mut current = match state.entry {
      Some(entry) => {
        self
          .entry_live(
            None,
            entry,
            state.top_level,
            config,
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
    for node in &pending_li {
      let Some(data) = pending_data.remove(node) else {
        continue;
      };
      if data.tombstone {
        if current.map(|(entry, _)| entry) == Some(*node) {
          current = self
            .entry_live(
              None,
              *node,
              current.map_or(0, |(_, top)| top),
              config,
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
        // The vector may land in a later commit; keep the queue row so the
        // node is retried instead of being silently lost.
        retain_set.insert(*node);
        continue;
      };
      let level = level_of(*node, config.m, config.max_level);
      if config.dim != 0 && vector.len() != config.dim {
        // A pending node whose vector width cannot match this graph is
        // unusable. Skipping it and dropping its queue row keeps one stale
        // width from blocking every later merge; nothing links it, so no
        // dangling edge is left behind. `entry_live` never returns a node
        // with a mismatched width, so this node is never the current entry.
        cleanup_li.push(*node);
        continue;
      }
      // A pending node that is already the entry must still be merged: its
      // rewrite may have refreshed its vector, so merging it from its preserved
      // adjacency rebuilds the links that connect the graph to the new payload.
      match current {
        Some((entry, top_level)) => {
          current = Some(
            self
              .merge_node(
                InsertTarget {
                  node: *node,
                  vector: &vector,
                  level,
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
          for layer in 0..=level {
            let layer = u8::try_from(layer).map_err(|_| Error::IdOverflow)?;
            overlay.insert(
              (layer, *node),
              NodeAdj::with_vector(config.quant_kind, Vec::new(), &vector),
            );
          }
          current = Some((*node, level));
        }
      }
    }

    // Remove every back-edge to a cleaned tombstone, otherwise a neighbor row
    // keeps pointing at an adjacency row this same commit deletes. Cleanup
    // nodes and their neighbors are gathered per level, so each level costs at
    // most two batched reads no matter how many deleted nodes shared them.
    let cleanup_set: HashSet<u64> = cleanup_li.iter().copied().collect();
    let max_layer = cleanup_li
      .iter()
      .map(|node| level_of(*node, config.m, config.max_level))
      .max()
      .unwrap_or(0);
    let mut edge_write_li: Vec<(AdjKey, NodeAdj)> = Vec::new();
    for layer in 0..=max_layer {
      let layer_u8 = u8::try_from(layer).map_err(|_| Error::IdOverflow)?;
      let node_li: Vec<u64> = cleanup_li
        .iter()
        .copied()
        .filter(|node| level_of(*node, config.m, config.max_level) >= layer)
        .collect();
      if node_li.is_empty() {
        continue;
      }
      let node_data = self.load_node_li(layer, &node_li, ctx).await?;
      let mut neighbor_set: HashSet<u64> = HashSet::new();
      for node in &node_li {
        let Some(data) = node_data.get(node) else {
          continue;
        };
        let Some(neighbor_li) = data.neighbor_li.as_deref() else {
          continue;
        };
        for &neighbor in neighbor_li {
          if cleanup_set.contains(&neighbor) || overlay.contains_key(&(layer_u8, neighbor)) {
            continue;
          }
          neighbor_set.insert(neighbor);
        }
      }
      if neighbor_set.is_empty() {
        continue;
      }
      let neighbor_li: Vec<u64> = neighbor_set.into_iter().collect();
      let neighbor_data = self.load_node_li(layer, &neighbor_li, ctx).await?;
      for neighbor in neighbor_li {
        let Some(data) = neighbor_data.get(&neighbor) else {
          continue;
        };
        let Some(list) = data.neighbor_li.as_deref() else {
          continue;
        };
        if list.iter().any(|id| cleanup_set.contains(id)) {
          let kept: Vec<u64> = list
            .iter()
            .copied()
            .filter(|id| !cleanup_set.contains(id))
            .collect();
          let row = match data.vector.as_deref() {
            Some(vector) => NodeAdj::with_vector(config.quant_kind, kept, vector),
            None => NodeAdj::plain(kept),
          };
          edge_write_li.push(((layer_u8, neighbor), row));
        }
      }
    }
    for (key, row) in edge_write_li {
      overlay.insert(key, row);
    }
    for row in overlay.values_mut() {
      row.neighbor_li.retain(|id| !cleanup_set.contains(id));
    }

    let mut mutation_li =
      Vec::with_capacity(overlay.len() + cleanup_li.len() * 4 + delta_raw_li.len() + 2);
    for ((level, node), row) in &overlay {
      mutation_li.push(MutationEntry::put(
        &self.adjacency_key(*level, *node),
        &encode_node_row(&row.neighbor_li, false, row.quant.as_ref()),
      ));
    }
    // A cleaned node leaves no mapping behind: the merge drops both mapping
    // rows with the graph rows, so a later writer of the same handle starts
    // from a free address instead of a dead one.
    let unbind_li = self.unbind_mapping_li(&cleanup_li, ctx.ts, budget).await?;
    mutation_li.extend(unbind_li);
    for node in &cleanup_li {
      let level = level_of(*node, config.m, config.max_level);
      mutation_li.push(MutationEntry::delete(&self.vector_key(*node)));
      mutation_li.push(MutationEntry::delete(&self.tombstone_key(*node)));
      for layer in 0..=level {
        let layer = u8::try_from(layer).map_err(|_| Error::IdOverflow)?;
        mutation_li.push(MutationEntry::delete(&self.adjacency_key(layer, *node)));
      }
    }
    for (key, _) in &delta_raw_li {
      let node = KvHnsw::node_of(&delta_prefix, key)?;
      if !retain_set.contains(&node) {
        mutation_li.push(MutationEntry::delete(key));
      }
    }
    if config_missing && config.dim != 0 {
      mutation_li.push(
        MutationEntry::put(&self.meta_key(), &config.encode()?).with_assertion(Assertion::NotExist),
      );
    }
    // `current` is `None` only when this batch merged no live vector at all, so
    // there is no live node to publish. Every entry migration that a batch of
    // live pending nodes can repair sets `current` to the first such node above,
    // and `cleanup_set` only holds nodes already tombstoned in this snapshot, so
    // a tombstoned node can never be `current`. A separate fallback over the
    // batch would therefore only re-pick a node `current` already names, which
    // is why it was removed instead of being kept behind an unreachable guard.
    let next_entry = current;
    let next_state = HnswState {
      entry: next_entry.map(|(entry, _)| entry),
      top_level: next_entry.map_or(0, |(_, top)| top),
      // The snapshot is newer than every tombstone this batch cleans, so it
      // is a sound frontier for the newest published deletion.
      delete_epoch: if cleanup_li.is_empty() {
        state.delete_epoch
      } else {
        state.delete_epoch.max(ctx.ts)
      },
    };
    // Only a real state change needs the state row, so two merges over
    // disjoint nodes do not serialize on an unchanged CAS key.
    if next_state != state {
      mutation_li.push(MutationEntry::put(&self.state_key(), &next_state.encode()?));
    }
    let processed_n = pending_li.len().saturating_sub(retain_set.len());
    if mutation_li.is_empty() {
      self.reconcile_pending(&pending_li, &retain_set, drained);
      return Ok(processed_n);
    }
    let primary = mutation_li
      .first()
      .map(|mutation| mutation.key.clone())
      .ok_or(Error::InvalidSpec("merge batch has no mutation"))?;
    self.commit_at(mutation_li, &primary, ctx).await?;

    // Only the rows this merge rewrote are stale; every unrelated warm entry
    // stays cached for the next search.
    for &(level, node) in overlay.keys() {
      self.upper.remove(level, node);
    }
    for node in &cleanup_li {
      self.vector_cache.remove(node);
      self.upper.remove_node(*node, config.max_level);
    }
    self.reconcile_pending(&pending_li, &retain_set, drained);
    Ok(processed_n)
  }

  /// Aligns the local queue view with the persisted prefix just observed.
  ///
  /// A drained scan is authoritative, so the local view becomes exactly the
  /// retained nodes: entries merged by another writer are dropped without
  /// ever being touched here. A truncated scan only removes the nodes it saw.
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
    } = target;
    let (entry, top_level) = entry;
    let merge_ctx = ReadCtx {
      ts: ctx.ts,
      budget: ctx.budget,
      overlay: Some(overlay),
      refresh: ctx.refresh,
    };
    let mut best = entry;
    let mut layer = top_level;
    while layer > level {
      best = self.greedy_at(vector, best, layer, merge_ctx).await?;
      layer -= 1;
    }
    let mut selected_li: Vec<(u8, Vec<u64>)> = Vec::with_capacity(level + 1);
    let mut layer = level.min(top_level);
    loop {
      let candidate_li = self
        .search_layer_at(vector, best, config.ef_construction, layer, merge_ctx)
        .await?;
      let selected: Vec<u64> = candidate_li
        .iter()
        .filter_map(|(id, _)| (*id != node).then_some(*id))
        .take(degree_of(config.m, layer))
        .collect();
      if let Some((best_id, _)) = candidate_li.first() {
        best = *best_id;
      }
      selected_li.push((
        u8::try_from(layer).map_err(|_| Error::IdOverflow)?,
        selected,
      ));
      if layer == 0 {
        break;
      }
      layer -= 1;
    }

    // Two batched passes per level: the first loads every selected neighbor
    // row and vector, the second loads the vectors a back-edge prune needs.
    // A merge therefore costs a bounded number of round trips instead of one
    // per neighbor.
    let mut write_li: Vec<(AdjKey, NodeAdj)> = Vec::with_capacity(level + 1);
    for layer in 0..=level {
      let layer_u8 = u8::try_from(layer).map_err(|_| Error::IdOverflow)?;
      let selected = selected_li
        .iter()
        .find_map(|(selected_layer, list)| (*selected_layer == layer_u8).then(|| list.clone()))
        .unwrap_or_default();
      // Empty rows still record that the node occupies this level.
      write_li.push((
        (layer_u8, node),
        NodeAdj::with_vector(config.quant_kind, selected.clone(), vector),
      ));
      if selected.is_empty() {
        continue;
      }
      let data_li = self.load_node_li(layer, &selected, merge_ctx).await?;
      let mut pending: Vec<PendingRow> = Vec::with_capacity(selected.len());
      for neighbor in &selected {
        let Some(data) = data_li.get(neighbor) else {
          continue;
        };
        let mut list = data
          .neighbor_li
          .as_deref()
          .map(<[u64]>::to_vec)
          .unwrap_or_default();
        if !list.contains(&node) {
          list.push(node);
        }
        pending.push((*neighbor, list, data.vector.as_deref().map(<[f32]>::to_vec)));
      }
      let degree = degree_of(config.m, usize::from(layer_u8));
      let mut prune_id_li: Vec<u64> = Vec::new();
      for (_, list, _) in &pending {
        if list.len() > degree {
          prune_id_li.extend(list.iter().copied());
        }
      }
      let prune_data: HashMap<u64, NodeData> = if prune_id_li.is_empty() {
        HashMap::new()
      } else {
        self.load_node_li(layer, &prune_id_li, merge_ctx).await?
      };
      for (neighbor, list, neighbor_vector) in pending {
        let list = self.prune_list(neighbor_vector.as_deref(), list, degree, &prune_data);
        let row = match neighbor_vector.as_deref() {
          Some(value) => NodeAdj::with_vector(config.quant_kind, list, value),
          None => NodeAdj::plain(list),
        };
        write_li.push(((layer_u8, neighbor), row));
      }
    }
    for (key, row) in write_li {
      overlay.insert(key, row);
    }
    if level > top_level {
      Ok((node, level))
    } else {
      Ok((entry, top_level))
    }
  }

  /// Keeps only the nearest live neighbors of one node at one level.
  ///
  /// The caller batches every vector this prune can need, so the function is
  /// pure and never touches the backend.
  fn prune_list(
    &self,
    node_vector: Option<&[f32]>,
    mut list: Vec<u64>,
    degree: usize,
    data_li: &HashMap<u64, NodeData>,
  ) -> Vec<u64> {
    if list.len() <= degree {
      return list;
    }
    let Some(node_vector) = node_vector else {
      return list;
    };
    let mut scored: Vec<(u64, f64)> = list
      .drain(..)
      .filter_map(|neighbor| {
        let data = data_li.get(&neighbor)?;
        if data.tombstone {
          return None;
        }
        let vector = data.vector.as_ref()?;
        Some((neighbor, self.metric.distance(node_vector, vector)))
      })
      .collect();
    scored.sort_by(|left, right| {
      ord_distance(left.1)
        .total_cmp(&ord_distance(right.1))
        .then_with(|| left.0.cmp(&right.0))
    });
    scored.truncate(degree);
    scored.into_iter().map(|(neighbor, _)| neighbor).collect()
  }
}
