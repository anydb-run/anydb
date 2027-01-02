//! Batched node loading, epoch-validated cache synchronization and prefix scans.

use core::mem::size_of;
use std::rc::Rc;

use anydb_spi_kv::{KeyRange, KvStore};
use ihash::{HashMap, HashMapExt};
use ordkey::{next_key, prefix_end};

use super::{KvHnswQuery, NodeData, ReadCtx, RowPair, SCAN_PAGE, usage};
use crate::{
  error::{Error, Result},
  hnsw::{
    codec::{
      HnswConfig, HnswState, decode_delete_log, decode_node_layer, decode_node_layers,
      decode_node_tombstone,
    },
    metric::{CachedVector, validate_vector_bytes},
  },
};

struct NodeLoadSpec {
  layer: Option<usize>,
  need_all_layers: bool,
  evict_missing_adj: bool,
  enforce_dim: bool,
}

impl<B: KvStore> KvHnswQuery<B> {
  /// Read-only snapshot of the configuration row and mutable state.
  ///
  /// When `!ctx.refresh`, synchronizes the local warm vector cache against
  /// `graph_epoch` and the change frontier in `delete_epoch`, evicting only the
  /// nodes the change log names. Sets `ctx.refresh` when `ctx.ts` reads a
  /// historical snapshot behind this handle's warm epochs, or when a concurrent
  /// writer advanced the graph epoch while the change log was being evicted.
  pub(super) async fn load_meta(
    &self,
    ctx: &mut ReadCtx<'_>,
  ) -> Result<(Option<HnswConfig>, HnswState)> {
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
    if let Some(cfg) = config
      && state.top_level > cfg.max_level
    {
      return Err(Error::CorruptEntry(
        "hnsw state top_level exceeds max_level",
      ));
    }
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

  /// Loads vector and merged adjacency+tombstone state for `id_li` at one level,
  /// hydrating every layer (used by merge/entry fallback paths).
  pub(super) async fn load_node_li(
    &self,
    layer: usize,
    id_li: &[u64],
    ctx: ReadCtx<'_>,
  ) -> Result<HashMap<u64, NodeData>> {
    self
      .load_nodes_inner(
        NodeLoadSpec {
          layer: Some(layer),
          need_all_layers: true,
          evict_missing_adj: true,
          enforce_dim: true,
        },
        id_li,
        ctx,
      )
      .await
  }

  /// Loads vector, tombstone state, and only `layer` neighbors via `layer_offsets`
  /// without allocating or decoding unrelated adjacency layers.
  pub(super) async fn load_node_layer_li(
    &self,
    layer: usize,
    id_li: &[u64],
    ctx: ReadCtx<'_>,
  ) -> Result<HashMap<u64, NodeData>> {
    self
      .load_nodes_inner(
        NodeLoadSpec {
          layer: Some(layer),
          need_all_layers: false,
          evict_missing_adj: true,
          enforce_dim: true,
        },
        id_li,
        ctx,
      )
      .await
  }

  /// Loads pending-merge nodes without evicting vectors that lack an adjacency row yet.
  ///
  /// Wrong-width vectors are returned rather than rejected so `flush_delta` can
  /// drop stale pending rows of mismatched dimension.
  pub(super) async fn load_pending_node_li(
    &self,
    layer: usize,
    id_li: &[u64],
    ctx: ReadCtx<'_>,
  ) -> Result<HashMap<u64, NodeData>> {
    self
      .load_nodes_inner(
        NodeLoadSpec {
          layer: Some(layer),
          need_all_layers: true,
          evict_missing_adj: false,
          enforce_dim: false,
        },
        id_li,
        ctx,
      )
      .await
  }

  /// Loads vector and tombstone state for `id_li` without decoding neighbor lists.
  pub(super) async fn load_vector_and_tombstone_li(
    &self,
    id_li: &[u64],
    ctx: ReadCtx<'_>,
  ) -> Result<HashMap<u64, NodeData>> {
    self
      .load_nodes_inner(
        NodeLoadSpec {
          layer: None,
          need_all_layers: false,
          evict_missing_adj: false,
          enforce_dim: true,
        },
        id_li,
        ctx,
      )
      .await
  }

  async fn load_nodes_inner(
    &self,
    spec: NodeLoadSpec,
    id_li: &[u64],
    ctx: ReadCtx<'_>,
  ) -> Result<HashMap<u64, NodeData>> {
    let NodeLoadSpec {
      layer,
      need_all_layers,
      evict_missing_adj,
      enforce_dim,
    } = spec;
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
            let dim_mismatch = self.config.get().is_some_and(|cfg| {
              cfg.dim != 0 && cfg.dim.checked_mul(size_of::<f32>()) != Some(raw.len())
            });
            if enforce_dim && dim_mismatch {
              return Err(Error::InvalidVector);
            }
            let cached = CachedVector::from_kv_bytes(raw);
            slot.vector = Some(cached.clone());
            if !dim_mismatch && let Some(epoch) = publish_epoch {
              self.vector_cache.insert(id, cached, epoch);
            }
          }
        }
        KeyKind::Adjacency => {
          if let Some(raw) = raw {
            if let Some(level) = layer {
              if need_all_layers {
                let decoded = decode_node_layers(&raw)?;
                slot.tombstone = decoded.tombstone;
                let rc_li: Vec<Rc<[u64]>> = decoded.layer_li.into_iter().map(Rc::from).collect();
                slot.neighbor_li = rc_li.get(level).cloned();
                slot.layer_li = Some(rc_li);
              } else {
                let (tombstone, layer_neighbors) = decode_node_layer(&raw, level)?;
                slot.tombstone = tombstone;
                slot.neighbor_li = layer_neighbors.map(Rc::from);
              }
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
  pub(super) async fn scan_prefix(
    &self,
    prefix: &[u8],
    limit: u32,
    ctx: ReadCtx<'_>,
  ) -> Result<Vec<RowPair>> {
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
  pub(super) async fn scan_page(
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
