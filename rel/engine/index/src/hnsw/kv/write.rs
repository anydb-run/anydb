//! HNSW writes: node persistence, tombstones and the incremental merge.

use std::slice::from_ref;

use anydb_base::{TimeoutBudget, hlc_to_tso_u64};
use anydb_catalog::{CatalogMutation, is_cas_conflict};
use anydb_spi_kv::{KvStore, KvTxn, WriteCond};
use hlc_clock::HlcTs;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

mod merge;

use merge::update_delete_log;

use super::{AdjMap, KvHnswIndex, NeighborRc, NodeAdj, NodeData, mapping::wait_retry};
use crate::{
  error::{Error, Result},
  hnsw::{
    codec::{
      HnswConfig, HnswState, KvHnsw, MARKER_VALUE, NodeLayers, decode_delete_log,
      decode_node_layers, encode_delete_log, encode_node_layers, encode_vector,
      mark_node_tombstone_bytes,
    },
    graph::{degree_of, level_of},
    metric::{CachedVector, QueryVec, ord_distance, validate_vector},
  },
};

/// Conditional-update attempts before a write conflict is reported.
const WRITE_RETRY_MAX: u32 = 16;

/// Whether one failure means another writer won the optimistic validation.
fn is_conflict(err: &Error) -> bool {
  matches!(err, Error::Kv(inner) if is_cas_conflict(inner))
}

/// Graph version and change frontier left behind by one committed write.
#[derive(Clone, Copy)]
struct WriteEpochs {
  /// Graph version every cache entry written by this batch is tagged with.
  graph: u64,
  /// Change frontier readers use for node-granular cache invalidation.
  delete: u64,
}

/// Staged result of one write attempt: new graph version and change frontier.
type WriteStaged = Result<WriteEpochs>;

/// Staged write payload plus its mutation list prior to commit.
type StagedBatch = Result<(WriteEpochs, Vec<CatalogMutation>)>;

/// Existing persisted rows loaded before staging a vector write.
struct ExistingWrite {
  layers: ExistingLayerMap,
  /// Nodes whose vector row already exists and is replaced by this write.
  overwritten_li: Vec<u64>,
}

/// Key slot requested by [`KvHnswIndex::load_existing_for_write`].
#[derive(Clone, Copy)]
enum WriteKeyKind {
  Vector,
  Adjacency,
  Delta,
}

/// Persisted merged adjacency rows of existing nodes keyed by `node`.
type ExistingLayerMap = HashMap<u64, NodeLayers>;

/// One live pending node about to be merged.
struct InsertTarget<'a> {
  node: u64,
  vector: &'a CachedVector,
  level: usize,
  existing_layers: Option<&'a [NeighborRc]>,
}

/// One node persisted by [`KvHnswIndex::put_and_enqueue_batch`].
pub struct NodeWrite<'a> {
  /// Node identifier.
  pub node: u64,
  /// Vector payload stored at the immutable vector row.
  pub vector: &'a [f32],
  /// Level-0 neighbors of the node.
  pub neighbor_li: &'a [u64],
}

impl<B: KvStore> KvHnswIndex<B> {
  /// Queues one node for the persisted background merge.
  ///
  /// The delta row is committed through the shared catalog commit kernel, so
  /// the queue survives node restarts and is visible to every node.
  pub async fn enqueue(&mut self, node: u64, budget: TimeoutBudget) -> Result<()> {
    self.clear_observed();
    let deadline = budget.effective_deadline_checked()?;
    let txn = self.backend.begin(deadline).await?;
    let start_ts = txn.start_ts();
    let key = self.delta_key(node);
    let state_key = self.state_key();
    let val_li = match self
      .batch_get_at(&[key.clone(), state_key.clone()], Some(start_ts), budget)
      .await
    {
      Ok(val_li) => val_li,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let mut iter = val_li.into_iter();
    let _delta_raw = iter.next().flatten();
    let state_raw = iter.next().flatten();
    let state = match state_raw.as_deref() {
      Some(raw) => match HnswState::decode(raw) {
        Ok(state) => state,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      },
      None => HnswState::default(),
    };
    let mut mutation_li = vec![CatalogMutation::put(&key, &MARKER_VALUE)];
    if let Some(raw_state) = state_raw.as_deref() {
      let next_state = HnswState {
        delta_empty: false,
        ..state
      };
      let encoded = match next_state.encode() {
        Ok(encoded) => encoded,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      if state.delta_empty || encoded.as_slice() != raw_state {
        mutation_li
          .push(CatalogMutation::put(&state_key, &encoded).with_cond(WriteCond::IfPresent));
      }
    }
    self.commit_txn_at(txn, mutation_li, budget).await?;
    self.pending.insert(node);
    Ok(())
  }

  /// Persists one vector and its level-0 adjacency, then caches both.
  ///
  /// The immutable configuration row is written only when it is still absent,
  /// so a concurrent writer can never overwrite another node's merge state.
  pub async fn put_node(
    &mut self,
    node: u64,
    vector: &[f32],
    neighbor_li: &[u64],
    budget: TimeoutBudget,
  ) -> Result<()> {
    validate_vector(vector)?;
    let write_li = [NodeWrite {
      node,
      vector,
      neighbor_li,
    }];
    let mut attempt = 0_u32;
    let epochs = loop {
      let deadline = budget.effective_deadline_checked()?;
      let txn = self.backend.begin(deadline).await?;
      let start_ts = txn.start_ts();
      let staged: StagedBatch = async {
        self.clear_observed();
        let (config_missing, config, state, state_exists) = self
          .config_for_write(start_ts, vector.len(), budget)
          .await?;
        let existing = self
          .load_existing_for_write(start_ts, &[node], false, budget)
          .await?;
        let mut mutation_li = Vec::with_capacity(7);
        self.stage_node_batch(&write_li, &existing.layers, &mut mutation_li)?;
        self
          .stage_pending_mapping_li(&[node], start_ts, budget, &mut mutation_li)
          .await?;
        let next_state = HnswState {
          delta_empty: if state_exists {
            state.delta_empty
          } else {
            true
          },
          ..state
        };
        let next_state = self
          .stage_changed_invalidation(
            &next_state,
            &existing.overwritten_li,
            start_ts,
            budget,
            &mut mutation_li,
          )
          .await?;
        let epochs = WriteEpochs {
          graph: next_state.graph_epoch,
          delete: next_state.delete_epoch,
        };
        if !state_exists || next_state != state {
          mutation_li.push(
            CatalogMutation::put(&self.state_key(), &next_state.encode()?).with_cond(
              if state_exists {
                WriteCond::IfPresent
              } else {
                WriteCond::IfAbsent
              },
            ),
          );
        }
        if config_missing {
          mutation_li.push(
            CatalogMutation::put(&self.meta_key(), &config.encode()?)
              .with_cond(WriteCond::IfAbsent),
          );
        }
        Ok((epochs, mutation_li))
      }
      .await;
      let result: WriteStaged = match staged {
        Ok((epochs, mutation_li)) => self
          .commit_txn_at(txn, mutation_li, budget)
          .await
          .map(|()| epochs),
        Err(err) => {
          let _ = txn.rollback().await;
          Err(err)
        }
      };
      match result {
        Ok(out) => break out,
        Err(err) if is_conflict(&err) && attempt + 1 < WRITE_RETRY_MAX => {
          wait_retry(attempt, budget).await?;
          attempt += 1;
        }
        Err(err) => {
          self.clear_pending_node_li(&[node]);
          return Err(err);
        }
      }
    };
    self.publish_epochs(epochs);
    self
      .vector_cache
      .insert(node, CachedVector::from_slice(vector), epochs.graph);
    self.clear_pending_node_li(&[node]);
    Ok(())
  }

  /// Persists and queues a batch of nodes in one transaction.
  ///
  /// A vector row and its pending-merge row become visible together, so a crash
  /// can never leave an unqueued vector. The caller must pass unique node ids.
  pub async fn put_and_enqueue_batch(
    &mut self,
    node_li: &[NodeWrite<'_>],
    budget: TimeoutBudget,
  ) -> Result<()> {
    let Some(first) = node_li.first() else {
      return Ok(());
    };
    let dim = first.vector.len();
    validate_vector(first.vector)?;
    for write in node_li {
      validate_vector(write.vector)?;
      if write.vector.len() != dim {
        return Err(Error::InvalidVector);
      }
    }
    let mut attempt = 0_u32;
    let epochs = loop {
      let deadline = budget.effective_deadline_checked()?;
      let txn = self.backend.begin(deadline).await?;
      let result: WriteStaged = self
        .stage_and_commit_batch(node_li, Vec::new(), txn, dim, budget)
        .await;
      match result {
        Ok(out) => break out,
        Err(err) if is_conflict(&err) && attempt + 1 < WRITE_RETRY_MAX => {
          wait_retry(attempt, budget).await?;
          attempt += 1;
        }
        Err(err) => {
          let node_id_li: Vec<u64> = node_li.iter().map(|write| write.node).collect();
          self.clear_pending_node_li(&node_id_li);
          return Err(err);
        }
      }
    };
    self.publish_epochs(epochs);
    self.finish_batch(node_li, epochs);
    Ok(())
  }

  /// Persists and queues a batch of nodes together with caller mutations
  /// inside caller-supplied transaction `txn`.
  pub async fn put_and_enqueue_batch_at(
    &mut self,
    node_li: &[NodeWrite<'_>],
    extra_li: Vec<CatalogMutation>,
    txn: B::Txn,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let Some(first) = node_li.first() else {
      let _ = txn.rollback().await;
      return Ok(());
    };
    let dim = first.vector.len();
    if let Err(err) = validate_vector(first.vector) {
      let _ = txn.rollback().await;
      return Err(err);
    }
    for write in node_li {
      if let Err(err) = validate_vector(write.vector) {
        let _ = txn.rollback().await;
        return Err(err);
      }
      if write.vector.len() != dim {
        let _ = txn.rollback().await;
        return Err(Error::InvalidVector);
      }
    }
    match self
      .stage_and_commit_batch(node_li, extra_li, txn, dim, budget)
      .await
    {
      Ok(epochs) => {
        self.publish_epochs(epochs);
        self.finish_batch(node_li, epochs);
        Ok(())
      }
      Err(err) => {
        let node_id_li: Vec<u64> = node_li.iter().map(|write| write.node).collect();
        self.clear_pending_node_li(&node_id_li);
        Err(err)
      }
    }
  }

  /// Stages and commits one node batch on `txn` without updating caches.
  async fn stage_and_commit_batch(
    &mut self,
    node_li: &[NodeWrite<'_>],
    extra_li: Vec<CatalogMutation>,
    txn: B::Txn,
    dim: usize,
    budget: TimeoutBudget,
  ) -> Result<WriteEpochs> {
    let start_ts = txn.start_ts();
    let staged: StagedBatch = async {
      self.clear_observed();
      let node_id_li: Vec<u64> = node_li.iter().map(|write| write.node).collect();
      let (config_missing, config, state, state_exists) =
        self.config_for_write(start_ts, dim, budget).await?;
      let existing = self
        .load_existing_for_write(start_ts, &node_id_li, true, budget)
        .await?;
      let mut mutation_li = Vec::with_capacity(node_li.len() * 5 + 3 + extra_li.len());
      self.stage_node_batch(node_li, &existing.layers, &mut mutation_li)?;
      for write in node_li {
        let key = self.delta_key(write.node);
        mutation_li.push(CatalogMutation::put(&key, &MARKER_VALUE));
      }
      self
        .stage_pending_mapping_li(&node_id_li, start_ts, budget, &mut mutation_li)
        .await?;
      let next_state = HnswState {
        delta_empty: false,
        ..state
      };
      let next_state = self
        .stage_changed_invalidation(
          &next_state,
          &existing.overwritten_li,
          start_ts,
          budget,
          &mut mutation_li,
        )
        .await?;
      let epochs = WriteEpochs {
        graph: next_state.graph_epoch,
        delete: next_state.delete_epoch,
      };
      if !state_exists || next_state != state {
        mutation_li.push(
          CatalogMutation::put(&self.state_key(), &next_state.encode()?).with_cond(
            if state_exists {
              WriteCond::IfPresent
            } else {
              WriteCond::IfAbsent
            },
          ),
        );
      }
      if config_missing {
        mutation_li.push(
          CatalogMutation::put(&self.meta_key(), &config.encode()?).with_cond(WriteCond::IfAbsent),
        );
      }
      mutation_li.extend(extra_li);
      if mutation_li.is_empty() {
        return Err(Error::InvalidSpec("batch has no mutation"));
      }
      Ok((epochs, mutation_li))
    }
    .await;
    let (epochs, mutation_li) = match staged {
      Ok(ok) => ok,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    self.commit_txn_at(txn, mutation_li, budget).await?;
    Ok(epochs)
  }

  /// Records the epochs this handle just observed locally.
  fn publish_epochs(&self, epochs: WriteEpochs) {
    if epochs.graph > self.epoch.get() {
      self.vector_cache.clear();
    }
    self.epoch.set(epochs.graph);
    self.delete_epoch.set(epochs.delete);
  }

  /// Publishes a committed batch into the warm vector cache and pending queue.
  fn finish_batch(&mut self, node_li: &[NodeWrite<'_>], epochs: WriteEpochs) {
    let node_id_li: Vec<u64> = node_li.iter().map(|write| write.node).collect();
    for write in node_li {
      self.vector_cache.insert(
        write.node,
        CachedVector::from_slice(write.vector),
        epochs.graph,
      );
      self.pending.insert(write.node);
    }
    self.clear_pending_node_li(&node_id_li);
  }

  /// Deletes one pending sync marker inside caller-supplied transaction `txn`.
  pub async fn commit_marker_delete_at(
    &self,
    marker_key: &[u8],
    txn: B::Txn,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let mutation = CatalogMutation::delete(marker_key).with_cond(WriteCond::IfPresent);
    self.commit_txn_at(txn, vec![mutation], budget).await?;
    Ok(())
  }

  /// Loads persisted vector widths, merged adjacency rows and optional delta
  /// markers for `node_li` in a single batched read.
  async fn load_existing_for_write(
    &self,
    start_ts: HlcTs,
    node_li: &[u64],
    include_delta: bool,
    budget: TimeoutBudget,
  ) -> Result<ExistingWrite> {
    if node_li.is_empty() {
      return Ok(ExistingWrite {
        layers: ExistingLayerMap::new(),
        overwritten_li: Vec::new(),
      });
    }
    let stride = if include_delta { 3 } else { 2 };
    let mut key_li = Vec::with_capacity(node_li.len() * stride);
    let mut key_kind_li = Vec::with_capacity(node_li.len() * stride);
    for &node in node_li {
      key_li.push(self.vector_key(node));
      key_kind_li.push((node, WriteKeyKind::Vector));
      key_li.push(self.adjacency_key(node));
      key_kind_li.push((node, WriteKeyKind::Adjacency));
      if include_delta {
        key_li.push(self.delta_key(node));
        key_kind_li.push((node, WriteKeyKind::Delta));
      }
    }
    let value_li = self.batch_get_at(&key_li, Some(start_ts), budget).await?;
    let mut layers = ExistingLayerMap::with_capacity(node_li.len());
    let mut overwritten_li = Vec::new();
    for ((node, kind), raw) in key_kind_li.into_iter().zip(value_li) {
      match kind {
        WriteKeyKind::Vector => {
          if raw.is_some() {
            overwritten_li.push(node);
          }
        }
        WriteKeyKind::Adjacency => {
          if let Some(raw) = raw {
            layers.insert(node, decode_node_layers(&raw)?);
          }
        }
        WriteKeyKind::Delta => {}
      }
    }
    Ok(ExistingWrite {
      layers,
      overwritten_li,
    })
  }

  /// Stages change-log invalidation for the nodes this write replaces.
  ///
  /// Readers evict exactly the logged node ids, so overwriting one vector never
  /// drops unrelated warm entries. Only a full change log rotates `graph_epoch`,
  /// which is the single bounded whole-graph invalidation left.
  async fn stage_changed_invalidation(
    &self,
    state: &HnswState,
    changed_li: &[u64],
    start_ts: HlcTs,
    budget: TimeoutBudget,
    mutation_li: &mut Vec<CatalogMutation>,
  ) -> Result<HnswState> {
    if changed_li.is_empty() {
      return Ok(*state);
    }
    let ts =
      hlc_to_tso_u64(start_ts).map_err(|err| Error::Catalog(anydb_catalog::Error::Wire(err)))?;
    let delete_epoch = state.delete_epoch.saturating_add(1).max(ts);
    let log_key = self.delete_log_key();
    let raw = self
      .batch_get_at(from_ref(&log_key), Some(start_ts), budget)
      .await?
      .into_iter()
      .next()
      .flatten();
    let mut log = match raw {
      Some(bytes) => decode_delete_log(&bytes)?,
      None => Vec::new(),
    };
    let overflow = update_delete_log(&mut log, changed_li, delete_epoch);
    mutation_li.push(CatalogMutation::put(&log_key, &encode_delete_log(&log)?));
    let graph_epoch = if overflow {
      state.graph_epoch.saturating_add(1)
    } else {
      state.graph_epoch
    };
    Ok(HnswState {
      graph_epoch,
      delete_epoch,
      ..*state
    })
  }

  /// Stages vector and merged live adjacency mutations for a batch of nodes.
  ///
  /// Rewriting a node preserves its existing upper layers while updating layer 0
  /// and clearing any previous tombstone flag in the merged row.
  fn stage_node_batch(
    &self,
    node_li: &[NodeWrite<'_>],
    existing: &ExistingLayerMap,
    mutation_li: &mut Vec<CatalogMutation>,
  ) -> Result<()> {
    for write in node_li {
      let vector_key = self.vector_key(write.node);
      let vector_value = encode_vector(write.vector)?;
      mutation_li.push(CatalogMutation::put(&vector_key, &vector_value));
      let mut layer_li = existing
        .get(&write.node)
        .map(|row| row.layer_li.clone())
        .unwrap_or_default();
      if layer_li.is_empty() {
        layer_li.push(Vec::new());
      }
      if !write.neighbor_li.is_empty() {
        let mut sorted = write.neighbor_li.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        layer_li[0] = sorted;
      } else {
        layer_li[0].sort_unstable();
        layer_li[0].dedup();
      }
      let refs: Vec<&[u64]> = layer_li.iter().map(Vec::as_slice).collect();
      let encoded = encode_node_layers(false, &refs)?;
      mutation_li.push(CatalogMutation::put(
        &self.adjacency_key(write.node),
        &encoded,
      ));
    }
    Ok(())
  }

  /// Reads or creates the immutable configuration for a write of `dim` widths.
  async fn config_for_write(
    &self,
    start_ts: HlcTs,
    dim: usize,
    budget: TimeoutBudget,
  ) -> Result<(bool, HnswConfig, HnswState, bool)> {
    let key_li = vec![self.meta_key(), self.state_key()];
    let value_li = self.batch_get_at(&key_li, Some(start_ts), budget).await?;
    let mut value_li = value_li.into_iter();
    let config_row = match value_li.next().flatten() {
      Some(raw) => Some(HnswConfig::decode(&raw)?),
      None => None,
    };
    let state_raw = value_li.next().flatten();
    let state = match state_raw.as_deref() {
      Some(raw) => HnswState::decode(raw)?,
      None => HnswState::default(),
    };
    let config = match config_row {
      Some(config) => {
        if config.metric != self.metric {
          return Err(Error::InvalidSpec(
            "persisted hnsw metric differs from this index",
          ));
        }
        self.config.set(Some(config));
        config
      }
      None => self.config_of(dim),
    };
    if config.dim != dim {
      return Err(Error::InvalidVector);
    }
    if state.top_level > config.max_level {
      return Err(Error::CorruptEntry(
        "hnsw state top_level exceeds max_level",
      ));
    }
    Ok((config_row.is_none(), config, state, state_raw.is_some()))
  }

  /// Marks `node` tombstoned inside its merged adjacency row and queues cleanup.
  pub async fn mark_tombstone(&mut self, node: u64, budget: TimeoutBudget) -> Result<()> {
    let deadline = budget.effective_deadline_checked()?;
    let txn = self.backend.begin(deadline).await?;
    self.mark_tombstone_at(node, Vec::new(), txn, budget).await
  }

  /// Marks `node` tombstoned inside caller-supplied transaction `txn`.
  pub async fn mark_tombstone_at(
    &mut self,
    node: u64,
    extra_li: Vec<CatalogMutation>,
    txn: B::Txn,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self.clear_observed();
    let start_ts = txn.start_ts();
    if let Err(err) = hlc_to_tso_u64(start_ts) {
      let _ = txn.rollback().await;
      return Err(Error::Catalog(anydb_catalog::Error::Wire(err)));
    }
    let adj_key = self.adjacency_key(node);
    let delta_key = self.delta_key(node);
    let state_key = self.state_key();
    let val_li = match self
      .batch_get_at(
        &[adj_key.clone(), delta_key.clone(), state_key.clone()],
        Some(start_ts),
        budget,
      )
      .await
    {
      Ok(val_li) => val_li,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let mut iter = val_li.into_iter();
    let adj_raw = iter.next().flatten();
    let _delta_raw = iter.next().flatten();
    let state_raw = iter.next().flatten();
    let tombstoned_adj = match mark_node_tombstone_bytes(adj_raw.as_deref()) {
      Ok(bytes) => bytes,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let mut mutation_li = Vec::with_capacity(3 + extra_li.len());
    mutation_li.push(CatalogMutation::put(&adj_key, &tombstoned_adj));
    mutation_li.push(CatalogMutation::put(&delta_key, &MARKER_VALUE));
    if let Some(raw_state) = state_raw.as_deref() {
      let state = match HnswState::decode(raw_state) {
        Ok(state) => state,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      let next_state = HnswState {
        delta_empty: false,
        ..state
      };
      let encoded = match next_state.encode() {
        Ok(encoded) => encoded,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      if state.delta_empty || encoded.as_slice() != raw_state {
        mutation_li
          .push(CatalogMutation::put(&state_key, &encoded).with_cond(WriteCond::IfPresent));
      }
    }
    mutation_li.extend(extra_li);
    self.commit_txn_at(txn, mutation_li, budget).await?;
    self.pending.insert(node);
    self.vector_cache.remove(&node);
    Ok(())
  }
}
