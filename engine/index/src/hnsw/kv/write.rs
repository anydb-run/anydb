//! HNSW writes: node persistence, tombstones and the incremental merge.

use std::rc::Rc;

use anydb_base::TimeoutBudget;
use anydb_catalog::{CatalogMutation, is_cas_conflict};
use anydb_spi_kv::{KvStore, KvTxn, WriteCond};
use hlc_clock::HlcTs;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

mod merge;

use super::{
  AdjKey, AdjMap, DEFAULT_HNSW_MAX_LEVEL, KvHnswIndex, NodeAdj, NodeData, mapping::wait_retry,
};
use crate::{
  error::{Error, Result, budget_deadline, hlc_to_tso_u64},
  hnsw::{
    codec::{
      HnswConfig, HnswState, KvHnsw, MARKER_VALUE, decode_node_row, encode_adjacency, encode_vector,
    },
    graph::{degree_of, level_of},
    metric::{ord_distance, validate_vector},
  },
};

/// Conditional-update attempts before a write conflict is reported.
const WRITE_RETRY_MAX: u32 = 16;

/// Whether one failure means another writer won the optimistic validation.
fn is_conflict(err: &Error) -> bool {
  matches!(err, Error::Kv(inner) if is_cas_conflict(inner))
}

/// Staged result of one write attempt: config, level-0 lists and new epoch.
type WriteStaged = Result<(HnswConfig, Vec<Vec<u64>>, u64)>;

/// Staged write payload plus its mutation list prior to commit.
type StagedBatch = Result<(HnswConfig, Vec<Vec<u64>>, u64, Vec<CatalogMutation>)>;

/// One adjacency row staged for a two-pass prune.
type PendingRow = (u64, Vec<u64>, Option<Vec<f32>>);

/// Persisted neighbor lists of existing nodes keyed by `(node, level)`.
type AdjRowMap = HashMap<(u64, u8), Vec<u64>>;

/// One live pending node about to be merged.
struct InsertTarget<'a> {
  node: u64,
  vector: &'a [f32],
  level: usize,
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
    let deadline = budget_deadline(budget)?;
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
      if state.delta_empty || encoded != raw_state {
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
    let (config, level0_li, graph_epoch) = loop {
      let deadline = budget_deadline(budget)?;
      let txn = self.backend.begin(deadline).await?;
      let start_ts = txn.start_ts();
      let staged: StagedBatch = async {
        self.clear_observed();
        let (config_missing, config, state, state_exists) = self
          .config_for_write(start_ts, vector.len(), budget)
          .await?;
        let existing = self
          .load_existing_adjacency(start_ts, &[node], config, budget)
          .await?;
        let tombstone_set = self
          .load_tombstone_set(start_ts, &[node], false, budget)
          .await?;
        let mut mutation_li = Vec::with_capacity(6);
        let level0_li =
          self.stage_node_batch(&write_li, &existing, &tombstone_set, &mut mutation_li)?;
        self
          .stage_pending_mapping_li(&[node], start_ts, budget, &mut mutation_li)
          .await?;
        let next_state = HnswState {
          graph_epoch: state.graph_epoch.saturating_add(1),
          delta_empty: if state_exists {
            state.delta_empty
          } else {
            true
          },
          ..state
        };
        mutation_li.push(
          CatalogMutation::put(&self.state_key(), &next_state.encode()?).with_cond(
            if state_exists {
              WriteCond::IfPresent
            } else {
              WriteCond::IfAbsent
            },
          ),
        );
        if config_missing {
          mutation_li.push(
            CatalogMutation::put(&self.meta_key(), &config.encode()?)
              .with_cond(WriteCond::IfAbsent),
          );
        }
        Ok((config, level0_li, next_state.graph_epoch, mutation_li))
      }
      .await;
      let result: WriteStaged = match staged {
        Ok((config, level0_li, graph_epoch, mutation_li)) => self
          .commit_txn_at(txn, mutation_li, budget)
          .await
          .map(|()| (config, level0_li, graph_epoch)),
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
    self.epoch.set(graph_epoch);
    self.vector_cache.insert(node, Rc::from(vector));
    self.upper.remove_node(node, config.max_level);
    let chosen = level0_li.into_iter().next().unwrap_or_default();
    self.upper.insert(0, node, Rc::from(chosen));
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
    let (config, level0_li, graph_epoch) = loop {
      let deadline = budget_deadline(budget)?;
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
    self.epoch.set(graph_epoch);
    self.finish_batch(node_li, config, level0_li);
    Ok(())
  }

  /// Persists and queues a batch of nodes together with caller mutations
  /// inside caller-supplied transaction `txn`.
  ///
  /// The caller owns the retry loop because it must re-read the pending sync
  /// marker and the current main row on a fresh transaction after a conflict.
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
      Ok((config, level0_li, graph_epoch)) => {
        self.epoch.set(graph_epoch);
        self.finish_batch(node_li, config, level0_li);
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
  ) -> Result<(HnswConfig, Vec<Vec<u64>>, u64)> {
    let start_ts = txn.start_ts();
    let staged: StagedBatch = async {
      self.clear_observed();
      let node_id_li: Vec<u64> = node_li.iter().map(|write| write.node).collect();
      let (config_missing, config, state, state_exists) =
        self.config_for_write(start_ts, dim, budget).await?;
      let existing = self
        .load_existing_adjacency(start_ts, &node_id_li, config, budget)
        .await?;
      let tombstone_set = self
        .load_tombstone_set(start_ts, &node_id_li, true, budget)
        .await?;
      let mut mutation_li = Vec::with_capacity(node_li.len() * 6 + 1 + extra_li.len());
      let level0_li =
        self.stage_node_batch(node_li, &existing, &tombstone_set, &mut mutation_li)?;
      for write in node_li {
        let key = self.delta_key(write.node);
        mutation_li.push(CatalogMutation::put(&key, &MARKER_VALUE));
      }
      self
        .stage_pending_mapping_li(&node_id_li, start_ts, budget, &mut mutation_li)
        .await?;
      let next_state = HnswState {
        graph_epoch: state.graph_epoch.saturating_add(1),
        delta_empty: false,
        ..state
      };
      mutation_li.push(
        CatalogMutation::put(&self.state_key(), &next_state.encode()?).with_cond(if state_exists {
          WriteCond::IfPresent
        } else {
          WriteCond::IfAbsent
        }),
      );
      if config_missing {
        mutation_li.push(
          CatalogMutation::put(&self.meta_key(), &config.encode()?).with_cond(WriteCond::IfAbsent),
        );
      }
      mutation_li.extend(extra_li);
      if mutation_li.is_empty() {
        return Err(Error::InvalidSpec("batch has no mutation"));
      }
      Ok((config, level0_li, next_state.graph_epoch, mutation_li))
    }
    .await;
    let (config, level0_li, graph_epoch, mutation_li) = match staged {
      Ok(ok) => ok,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    self.commit_txn_at(txn, mutation_li, budget).await?;
    Ok((config, level0_li, graph_epoch))
  }

  /// Publishes a committed batch into the warm caches and pending queue.
  fn finish_batch(
    &mut self,
    node_li: &[NodeWrite<'_>],
    config: HnswConfig,
    level0_li: Vec<Vec<u64>>,
  ) {
    let node_id_li: Vec<u64> = node_li.iter().map(|write| write.node).collect();
    for (write, neighbor_li) in node_li.iter().zip(level0_li) {
      self.vector_cache.insert(write.node, Rc::from(write.vector));
      self.upper.remove_node(write.node, config.max_level);
      self.upper.insert(0, write.node, Rc::from(neighbor_li));
      self.pending.insert(write.node);
    }
    self.clear_pending_node_li(&node_id_li);
  }

  /// Deletes one pending sync marker inside caller-supplied transaction `txn`.
  ///
  /// Used when a tombstone has no mapped graph node: the marker still has to
  /// be retired atomically against the snapshot it was read at.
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

  /// Loads the persisted adjacency of every existing node in one batched read.
  ///
  /// The row of a node that has never been written is absent from the result.
  /// Reading every level the node can own lets a rewrite refresh the embedded
  /// vectors instead of leaving the previous payload behind.
  async fn load_existing_adjacency(
    &self,
    start_ts: HlcTs,
    node_li: &[u64],
    config: HnswConfig,
    budget: TimeoutBudget,
  ) -> Result<AdjRowMap> {
    if node_li.is_empty() {
      return Ok(AdjRowMap::new());
    }
    let mut key_li = Vec::with_capacity(node_li.len() * 2);
    let mut key_kind_li = Vec::with_capacity(node_li.len() * 2);
    for &node in node_li {
      key_li.push(self.vector_key(node));
      key_kind_li.push((node, None));
      let level = level_of(node, config.m, config.max_level);
      for layer in 0..=level {
        let layer_u8 = u8::try_from(layer).map_err(|_| Error::IdOverflow)?;
        key_li.push(self.adjacency_key(layer_u8, node));
        key_kind_li.push((node, Some(layer_u8)));
      }
    }
    let value_li = self.batch_get_at(&key_li, Some(start_ts), budget).await?;
    let mut out = AdjRowMap::with_capacity(key_kind_li.len());
    for ((node, level), raw) in key_kind_li.into_iter().zip(value_li) {
      if let (Some(level), Some(raw)) = (level, raw) {
        out.insert((node, level), decode_node_row(&raw)?.neighbor_li);
      }
    }
    Ok(out)
  }

  /// Stages vector, adjacency and tombstone mutations for a batch of nodes.
  ///
  /// A rewrite keeps the persisted neighbor lists so the merge can relink the
  /// node.
  fn stage_node_batch(
    &self,
    node_li: &[NodeWrite<'_>],
    existing: &AdjRowMap,
    tombstone_set: &HashSet<u64>,
    mutation_li: &mut Vec<CatalogMutation>,
  ) -> Result<Vec<Vec<u64>>> {
    let mut level0_li = Vec::with_capacity(node_li.len());
    for write in node_li {
      let vector_key = self.vector_key(write.node);
      let vector_value = encode_vector(write.vector)?;
      mutation_li.push(CatalogMutation::put(&vector_key, &vector_value));
      let mut neighbor_li = if write.neighbor_li.is_empty() {
        existing.get(&(write.node, 0)).cloned().unwrap_or_default()
      } else {
        write.neighbor_li.to_vec()
      };
      neighbor_li.sort_unstable();
      neighbor_li.dedup();
      let adjacency_key = self.adjacency_key(0, write.node);
      mutation_li.push(CatalogMutation::put(
        &adjacency_key,
        &encode_adjacency(&neighbor_li),
      ));
      // Only a node that was previously tombstoned needs its tombstone
      // removed; an unconditional delete could resurrect a concurrent delete.
      if tombstone_set.contains(&write.node) {
        mutation_li.push(CatalogMutation::delete(&self.tombstone_key(write.node)));
      }
      level0_li.push(neighbor_li);
    }
    Ok(level0_li)
  }

  /// Loads which of `node_li` currently carry a tombstone row.
  ///
  /// The same batched read records the old width of every tombstone key and,
  /// when `include_delta` is set, every pending-merge key so usage accounting
  /// never guesses their previous size from instance-local state.
  async fn load_tombstone_set(
    &self,
    start_ts: HlcTs,
    node_li: &[u64],
    include_delta: bool,
    budget: TimeoutBudget,
  ) -> Result<HashSet<u64>> {
    if node_li.is_empty() {
      return Ok(HashSet::new());
    }
    let key_cap = if include_delta {
      node_li.len().saturating_mul(2)
    } else {
      node_li.len()
    };
    let mut key_li = Vec::with_capacity(key_cap);
    let mut key_kind_li = Vec::with_capacity(key_cap);
    for &node in node_li {
      key_li.push(self.tombstone_key(node));
      key_kind_li.push((node, true));
      if include_delta {
        key_li.push(self.delta_key(node));
        key_kind_li.push((node, false));
      }
    }
    let value_li = self.batch_get_at(&key_li, Some(start_ts), budget).await?;
    let mut out = HashSet::with_capacity(node_li.len());
    for ((node, is_tombstone), raw) in key_kind_li.into_iter().zip(value_li) {
      if is_tombstone && raw.is_some() {
        out.insert(node);
      }
    }
    Ok(out)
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
    Ok((config_row.is_none(), config, state, state_raw.is_some()))
  }

  /// Persists a tombstone and its merge row under `budget`.
  ///
  /// The tombstone value is the deletion epoch, which is strictly monotonic,
  /// so the merge can advance the state row's deletion frontier without reading
  /// every row.
  pub async fn mark_tombstone(&mut self, node: u64, budget: TimeoutBudget) -> Result<()> {
    let deadline = budget_deadline(budget)?;
    let txn = self.backend.begin(deadline).await?;
    self.mark_tombstone_at(node, Vec::new(), txn, budget).await
  }

  /// Persists a tombstone and its merge row inside caller-supplied transaction `txn`.
  pub async fn mark_tombstone_at(
    &mut self,
    node: u64,
    extra_li: Vec<CatalogMutation>,
    txn: B::Txn,
    budget: TimeoutBudget,
  ) -> Result<()> {
    self.clear_observed();
    let start_ts = txn.start_ts();
    let epoch = match hlc_to_tso_u64(start_ts) {
      Ok(epoch) => epoch,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let tombstone_key = self.tombstone_key(node);
    let delta_key = self.delta_key(node);
    let state_key = self.state_key();
    if let Err(err) = self
      .load_tombstone_set(start_ts, &[node], true, budget)
      .await
    {
      let _ = txn.rollback().await;
      return Err(err);
    }
    let state_raw = match self.get_row_at(&state_key, Some(start_ts), budget).await {
      Ok(raw) => raw,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    let mut mutation_li = Vec::with_capacity(3 + extra_li.len());
    mutation_li.push(CatalogMutation::put(&tombstone_key, &epoch.to_be_bytes()));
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
      if state.delta_empty || encoded != raw_state {
        mutation_li
          .push(CatalogMutation::put(&state_key, &encoded).with_cond(WriteCond::IfPresent));
      }
    }
    mutation_li.extend(extra_li);
    self.commit_txn_at(txn, mutation_li, budget).await?;
    self.pending.insert(node);
    self.vector_cache.remove(&node);
    let max_level = self
      .config
      .get()
      .map_or(DEFAULT_HNSW_MAX_LEVEL, |config| config.max_level);
    self.upper.remove_node(node, max_level);
    Ok(())
  }
}
