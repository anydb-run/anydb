//! HNSW writes: node persistence, tombstones and the incremental merge.

use std::{rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_catalog::is_cas_conflict;
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode, TiKvTxn};
use anydb_kv_proto::kvrpcpb::Assertion;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

mod merge;

use super::{
  AdjKey, AdjMap, DEFAULT_HNSW_MAX_LEVEL, KvHnswIndex, NodeAdj, NodeData, REQUEST_SOURCE, ReadCtx,
};
use super::mapping::wait_retry;
use crate::{
  error::{Error, Result},
  hnsw::{
    codec::{
      ADJACENCY_TAG, HnswConfig, HnswState, KvHnsw, MARKER_VALUE, decode_node_row,
      encode_node_row, encode_vector,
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

/// Staged result of one write attempt: the config and each node's level-0 list.
type WriteStaged = Result<(HnswConfig, Vec<Vec<u64>>)>;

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

impl<B: KvClient> KvHnswIndex<B> {
  /// Queues one node for the persisted background merge.
  ///
  /// The delta row is committed through the shared catalog commit kernel, so
  /// the queue survives node restarts and is visible to every node.
  pub async fn enqueue(&mut self, node: u64, budget: TimeoutBudget) -> Result<()> {
    let key = self.delta_key(node);
    self
      .commit_fresh(vec![MutationEntry::put(&key, &MARKER_VALUE)], &key, budget)
      .await?;
    self.pending.insert(node);
    Ok(())
  }

  /// Queues one node inside a caller-owned transaction.
  ///
  /// The local queue view is not touched before the caller commits: a rolled
  /// back transaction must not leave a permanent phantom entry behind.
  pub fn enqueue_in_txn<C: KvClient + Clone + 'static>(
    &mut self,
    txn: &mut TiKvTxn<C>,
    node: u64,
  ) -> Result<()> {
    txn.put(&self.delta_key(node), &MARKER_VALUE)?;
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
    let (config, level0_li) = loop {
      let result: WriteStaged = async {
        let start_ts = self.backend.tso().await?;
        let (config_missing, config) = self
          .config_for_write(start_ts, vector.len(), budget)
          .await?;
        let existing = self
          .load_existing_adjacency(start_ts, &[node], config, budget)
          .await?;
        let mut mutation_li = Vec::with_capacity(6);
        let level0_li =
          self.stage_node_batch(&write_li, &existing, config, &mut mutation_li)?;
        self
          .stage_pending_mapping_li(&[node], start_ts, budget, &mut mutation_li)
          .await?;
        if config_missing {
          mutation_li.push(
            MutationEntry::put(&self.meta_key(), &config.encode()?)
              .with_assertion(Assertion::NotExist),
          );
        }
        let primary = self.vector_key(node);
        self
          .commit_at(mutation_li, &primary, ReadCtx::read(start_ts, budget))
          .await?;
        Ok((config, level0_li))
      }
      .await;
      match result {
        Ok(out) => break out,
        Err(err) if is_conflict(&err) && attempt + 1 < WRITE_RETRY_MAX => {
          wait_retry(attempt, budget).await?;
          attempt += 1;
        }
        Err(err) => return Err(err),
      }
    };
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
    let node_id_li: Vec<u64> = node_li.iter().map(|write| write.node).collect();
    let mut attempt = 0_u32;
    let (config, level0_li) = loop {
      let result: WriteStaged = async {
        let start_ts = self.backend.tso().await?;
        let (config_missing, config) = self
          .config_for_write(start_ts, dim, budget)
          .await?;
        let existing = self
          .load_existing_adjacency(start_ts, &node_id_li, config, budget)
          .await?;
        let mut mutation_li = Vec::with_capacity(node_li.len() * 6 + 1);
        let level0_li =
          self.stage_node_batch(node_li, &existing, config, &mut mutation_li)?;
        for write in node_li {
          mutation_li.push(MutationEntry::put(
            &self.delta_key(write.node),
            &MARKER_VALUE,
          ));
        }
        self
          .stage_pending_mapping_li(&node_id_li, start_ts, budget, &mut mutation_li)
          .await?;
        if config_missing {
          mutation_li.push(
            MutationEntry::put(&self.meta_key(), &config.encode()?)
              .with_assertion(Assertion::NotExist),
          );
        }
        let primary = mutation_li
          .first()
          .map(|mutation| mutation.key.clone())
          .ok_or(Error::InvalidSpec("batch has no mutation"))?;
        self
          .commit_at(mutation_li, &primary, ReadCtx::read(start_ts, budget))
          .await?;
        Ok((config, level0_li))
      }
      .await;
      match result {
        Ok(out) => break out,
        Err(err) if is_conflict(&err) && attempt + 1 < WRITE_RETRY_MAX => {
          wait_retry(attempt, budget).await?;
          attempt += 1;
        }
        Err(err) => return Err(err),
      }
    };
    for (write, neighbor_li) in node_li.iter().zip(level0_li) {
      self.vector_cache.insert(write.node, Rc::from(write.vector));
      self.upper.remove_node(write.node, config.max_level);
      self.upper.insert(0, write.node, Rc::from(neighbor_li));
      self.pending.insert(write.node);
    }
    self.clear_pending_node_li(&node_id_li);
    Ok(())
  }

  /// Loads the persisted adjacency of every existing node in one batched read.
  ///
  /// The row of a node that has never been written is absent from the result.
  /// Reading every level the node can own lets a rewrite refresh the embedded
  /// vectors instead of leaving the previous payload behind.
  async fn load_existing_adjacency(
    &self,
    start_ts: u64,
    node_li: &[u64],
    config: HnswConfig,
    budget: TimeoutBudget,
  ) -> Result<AdjRowMap> {
    let mut key_li = Vec::new();
    let mut key_level_li = Vec::new();
    for &node in node_li {
      let level = level_of(node, config.m, config.max_level);
      for layer in 0..=level {
        let layer_u8 = u8::try_from(layer).map_err(|_| Error::IdOverflow)?;
        key_li.push(self.adjacency_key(layer_u8, node));
        key_level_li.push((node, layer_u8));
      }
    }
    if key_li.is_empty() {
      return Ok(AdjRowMap::new());
    }
    let value_li = self
      .backend
      .get(GetReq {
        key_li,
        ts: start_ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(LocalHipStr::from(REQUEST_SOURCE)),
      })
      .await?;
    let mut out = AdjRowMap::with_capacity(key_level_li.len());
    for ((node, level), raw) in key_level_li.into_iter().zip(value_li) {
      if let Some(raw) = raw {
        out.insert((node, level), decode_node_row(&raw)?.neighbor_li);
      }
    }
    Ok(out)
  }

  /// Stages vector, adjacency and tombstone mutations for a batch of nodes.
  ///
  /// A rewrite keeps the persisted neighbor lists so the merge can relink the
  /// node, while every existing adjacency row is re-encoded with the new
  /// quantized vector so no stale higher-level payload survives.
  fn stage_node_batch(
    &self,
    node_li: &[NodeWrite<'_>],
    existing: &AdjRowMap,
    config: HnswConfig,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Vec<Vec<u64>>> {
    let mut level0_li = Vec::with_capacity(node_li.len());
    for write in node_li {
      let quant = config.quant_kind.quantize(write.vector)?;
      mutation_li.push(MutationEntry::put(
        &self.vector_key(write.node),
        &encode_vector(write.vector)?,
      ));
      let mut neighbor_li = if write.neighbor_li.is_empty() {
        existing.get(&(write.node, 0)).cloned().unwrap_or_default()
      } else {
        write.neighbor_li.to_vec()
      };
      neighbor_li.sort_unstable();
      neighbor_li.dedup();
      mutation_li.push(MutationEntry::put(
        &self.adjacency_key(0, write.node),
        &encode_node_row(&neighbor_li, false, Some(&quant)),
      ));
      let level = level_of(write.node, config.m, config.max_level);
      for layer in 1..=level {
        let layer_u8 = u8::try_from(layer).map_err(|_| Error::IdOverflow)?;
        let Some(old_neighbor_li) = existing.get(&(write.node, layer_u8)) else {
          continue;
        };
        mutation_li.push(MutationEntry::put(
          &self.adjacency_key(layer_u8, write.node),
          &encode_node_row(old_neighbor_li, false, Some(&quant)),
        ));
      }
      mutation_li.push(MutationEntry::delete(&self.tombstone_key(write.node)));
      level0_li.push(neighbor_li);
    }
    Ok(level0_li)
  }

  /// Reads or creates the immutable configuration for a write of `dim` widths.
  async fn config_for_write(
    &self,
    start_ts: u64,
    dim: usize,
    budget: TimeoutBudget,
  ) -> Result<(bool, HnswConfig)> {
    let value_li = self
      .backend
      .get(GetReq {
        key_li: vec![self.meta_key()],
        ts: start_ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(LocalHipStr::from(REQUEST_SOURCE)),
      })
      .await?;
    let config_row = match value_li.into_iter().next().flatten() {
      Some(raw) => Some(HnswConfig::decode(&raw)?),
      None => None,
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
    Ok((config_row.is_none(), config))
  }

  /// Persists one vector and its per-level adjacency inside a caller transaction.
  ///
  /// A rewrite keeps every persisted level of an existing node and refreshes
  /// its quantized payload instead of overwriting only level 0.
  pub async fn put_node_in_txn<C: KvClient + Clone + 'static>(
    &mut self,
    txn: &mut TiKvTxn<C>,
    node: u64,
    vector: &[f32],
    neighbor_li: &[u64],
    budget: TimeoutBudget,
  ) -> Result<()> {
    validate_vector(vector)?;
    txn.set_budget(budget);
    let config_key = self.meta_key();
    let config_row = match txn.get(&config_key).await? {
      Some(raw) => Some(HnswConfig::decode(&raw)?),
      None => None,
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
      None => self.config_of(vector.len()),
    };
    if config.dim != vector.len() {
      return Err(Error::InvalidVector);
    }
    let quant = config.quant_kind.quantize(vector)?;
    // Preserve every persisted level of an existing node, refreshing its
    // quantized payload so a rewrite cannot strip the upper-layer rows that
    // keep the graph connected above level 0.
    let level = level_of(node, config.m, config.max_level);
    let level0_key = self.adjacency_key(0, node);
    let mut level0_neighbor_li = if neighbor_li.is_empty() {
      match txn.get(&level0_key).await? {
        Some(raw) => decode_node_row(&raw)?.neighbor_li,
        None => Vec::new(),
      }
    } else {
      neighbor_li.to_vec()
    };
    level0_neighbor_li.sort_unstable();
    level0_neighbor_li.dedup();
    let mut adj_li: Vec<(u8, Vec<u64>)> = Vec::with_capacity(level + 1);
    adj_li.push((0, level0_neighbor_li));
    for layer in 1..=level {
      let layer_u8 = u8::try_from(layer).map_err(|_| Error::IdOverflow)?;
      let key = self.adjacency_key(layer_u8, node);
      let Some(raw) = txn.get(&key).await? else {
        continue;
      };
      adj_li.push((layer_u8, decode_node_row(&raw)?.neighbor_li));
    }
    self.stage_pending_mapping_in_txn(txn, node).await?;
    txn.put(&self.vector_key(node), &encode_vector(vector)?)?;
    for (layer_u8, neighbor_li) in adj_li {
      txn.put(
        &self.adjacency_key(layer_u8, node),
        &encode_node_row(&neighbor_li, false, Some(&quant)),
      )?;
    }
    txn.put(&self.delta_key(node), &MARKER_VALUE)?;
    txn.delete(&self.tombstone_key(node))?;
    if config_row.is_none() {
      txn.put_with_assertion(&config_key, &config.encode()?, Some(Assertion::NotExist))?;
    }
    Ok(())
  }

  /// Persists a tombstone and its merge row under `budget`.
  ///
  /// The tombstone value is the deletion epoch, which is exactly the commit
  /// timestamp of this write: it is strictly monotonic, so the merge can
  /// advance the state row's deletion frontier without reading every row.
  pub async fn mark_tombstone(&mut self, node: u64, budget: TimeoutBudget) -> Result<()> {
    let tombstone_key = self.tombstone_key(node);
    let delta_key = self.delta_key(node);
    let epoch = self.backend.tso().await?;
    self
      .commit_at(
        vec![
          MutationEntry::put(&tombstone_key, &epoch.to_be_bytes()),
          MutationEntry::put(&delta_key, &MARKER_VALUE),
        ],
        &tombstone_key,
        ReadCtx::read(epoch, budget),
      )
      .await?;
    self.pending.insert(node);
    self.vector_cache.remove(&node);
    let max_level = self
      .config
      .get()
      .map_or(DEFAULT_HNSW_MAX_LEVEL, |config| config.max_level);
    self.upper.remove_node(node, max_level);
    Ok(())
  }

  /// Persists a tombstone and its merge row inside a caller transaction.
  ///
  /// The caller owns the commit, so neither the local queue view nor any
  /// process-local cache is touched here.
  pub fn mark_tombstone_in_txn<C: KvClient + Clone + 'static>(
    &mut self,
    txn: &mut TiKvTxn<C>,
    node: u64,
  ) -> Result<()> {
    txn.put(&self.tombstone_key(node), &txn.start_ts().to_be_bytes())?;
    txn.put(&self.delta_key(node), &MARKER_VALUE)?;
    Ok(())
  }
}
