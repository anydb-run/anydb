//! Stateless, TiKV-backed HNSW index.
//!
//! The authoritative graph metadata, vectors, adjacency rows, tombstones and
//! the pending-merge queue all live under the index prefix in TiKV. Every node
//! can therefore serve a search or a merge without sharing memory with any
//! other node. The two [`BoundedLru`] caches are read-through only: a miss
//! reloads from TiKV at the same timestamp, so an evicted vector can never
//! disappear from a result set.

use std::{rc::Rc, time::Instant};

use anydb_base::{TimeoutBudget, strinc};
use anydb_catalog::{BoundedLru, commit_mutation_li, commit_mutation_li_at};
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode, ScanReq};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

use crate::{
  error::{Error, Result},
  hnsw::{
    codec::{HnswConfig, HnswState, KvHnsw, decode_adjacency, decode_vector},
    metric::VectorMetric,
  },
};

mod search;
mod write;

/// Default graph degree when the index has no persisted metadata yet.
pub const DEFAULT_HNSW_M: usize = 16;
/// Default construction beam when the index has no persisted metadata yet.
pub const DEFAULT_HNSW_EF_CONSTRUCTION: usize = 64;
/// Default maximum level when the index has no persisted metadata yet.
pub const DEFAULT_HNSW_MAX_LEVEL: usize = 12;
/// Page size of one streaming scan.
const SCAN_PAGE: u32 = 1_024;
/// Metrics label of internal vector search reads and writes.
const REQUEST_SOURCE: &str = "internal_hnsw";

/// One cached adjacency row.
type NeighborRc = Rc<[u64]>;

/// Key of one persisted adjacency row.
type AdjKey = (u8, u64);

/// In-batch adjacency rows keyed by level and node.
type AdjMap = HashMap<AdjKey, Vec<u64>>;

/// Adjacency cache keyed by `(level, node)`.
type UpperRow = BoundedLru<AdjKey, NeighborRc>;

/// Read-through cache of adjacency rows keyed by `(level, node)`.
pub struct UpperLayerCache {
  entry: UpperRow,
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
  pub fn get(&self, level: u8, node: u64) -> Option<NeighborRc> {
    self.entry.get(&(level, node))
  }

  /// Inserts or refreshes one neighbor list.
  #[inline]
  pub fn insert(&self, level: u8, node: u64, neighbor_li: NeighborRc) {
    self.entry.insert((level, node), neighbor_li);
  }

  /// Drops one node.
  #[inline]
  pub fn remove(&self, level: u8, node: u64) -> Option<NeighborRc> {
    self.entry.remove(&(level, node))
  }

  /// Drops every level of one node.
  pub fn remove_node(&self, node: u64, top_level: u8) {
    for level in 0..=top_level {
      self.entry.remove(&(level, node));
    }
  }

  /// Drops every cached row.
  #[inline]
  pub fn clear(&self) {
    self.entry.clear();
  }

  /// Number of cached rows.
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

/// One vector index over a TiKV backend.
pub struct KvHnswIndex<B: KvClient> {
  backend: B,
  spec: KvHnsw,
  metric: VectorMetric,
  upper: UpperLayerCache,
  vector_cache: BoundedLru<u64, Rc<[f32]>>,
}

/// One read snapshot plus the in-batch adjacency overlay of a merge.
#[derive(Clone, Copy)]
struct ReadCtx<'a> {
  ts: u64,
  budget: TimeoutBudget,
  overlay: Option<&'a AdjMap>,
}

impl ReadCtx<'_> {
  /// A plain read with no pending merge writes.
  const fn read(ts: u64, budget: TimeoutBudget) -> ReadCtx<'static> {
    ReadCtx {
      ts,
      budget,
      overlay: None,
    }
  }
}

/// Graph rows loaded for one node at one level.
#[derive(Debug, Clone, Default)]
struct NodeData {
  vector: Option<Rc<[f32]>>,
  neighbor_li: Option<Rc<[u64]>>,
  tombstone: bool,
}

impl<B: KvClient> KvHnswIndex<B> {
  /// Creates an index over `backend` with the given metric and cache capacity.
  pub fn new(backend: B, spec: KvHnsw, metric: VectorMetric, cache_cap: usize) -> Result<Self> {
    spec.validate()?;
    Ok(Self {
      backend,
      spec,
      metric,
      upper: UpperLayerCache::new(cache_cap)?,
      vector_cache: BoundedLru::new(cache_cap)?,
    })
  }

  /// Index location.
  #[inline]
  pub const fn spec(&self) -> &KvHnsw {
    &self.spec
  }

  /// Distance metric.
  #[inline]
  pub const fn metric(&self) -> VectorMetric {
    self.metric
  }

  /// Number of pending merges buffered by this handle.
  ///
  /// The pending queue is authoritative in TiKV, so a handle keeps no local
  /// counter and always reports zero buffered merges.
  #[inline]
  pub const fn delta_len(&self) -> usize {
    0
  }

  /// Read-only snapshot of the configuration row and mutable state.
  ///
  /// The configuration is `None` until the first writer establishes it.
  async fn load_meta(&self, ctx: ReadCtx<'_>) -> Result<(Option<HnswConfig>, HnswState)> {
    let config_key = self.spec.meta_key()?;
    let state_key = self.spec.state_key()?;
    let value_li = self
      .backend
      .get(GetReq {
        key_li: vec![config_key, state_key],
        ts: ctx.ts,
        mode: ReadMode::Leader,
        budget: ctx.budget,
        now: Instant::now(),
        request_source: Some(LocalHipStr::from(REQUEST_SOURCE)),
      })
      .await?;
    let mut value_li = value_li.into_iter();
    let config = match value_li.next().flatten() {
      Some(raw) => Some(HnswConfig::decode(&raw)?),
      None => None,
    };
    if let Some(config) = config
      && config.dim != 0
      && config.metric != self.metric
    {
      return Err(Error::InvalidSpec(
        "persisted hnsw metric differs from this index",
      ));
    }
    let state = match value_li.next().flatten() {
      Some(raw) => HnswState::decode(&raw)?,
      None => HnswState::default(),
    };
    Ok((config, state))
  }

  /// Loads vector, adjacency and tombstone state for `id_li` at one level.
  ///
  /// The overlay carries adjacency rows already rewritten by the current merge
  /// batch, so a later read sees the in-batch value instead of the snapshot.
  async fn load_node_li(
    &self,
    layer: usize,
    id_li: &[u64],
    ctx: ReadCtx<'_>,
  ) -> Result<HashMap<u64, NodeData>> {
    let level = u8::try_from(layer).map_err(|_| Error::IdOverflow)?;
    let mut out: HashMap<u64, NodeData> = HashMap::with_capacity(id_li.len());
    let mut key_li = Vec::with_capacity(id_li.len() * 3);
    let mut key_meta_li: Vec<(u64, KeyKind)> = Vec::with_capacity(id_li.len() * 3);
    for &id in id_li {
      if out.contains_key(&id) {
        continue;
      }
      out.insert(id, NodeData::default());
      if let Some(vector) = self.vector_cache.get(&id) {
        if let Some(slot) = out.get_mut(&id) {
          slot.vector = Some(vector);
        }
      } else {
        key_li.push(self.spec.vector_key(id)?);
        key_meta_li.push((id, KeyKind::Vector));
      }
      if let Some(adjacency) = ctx.overlay.and_then(|map| map.get(&(level, id))) {
        if let Some(slot) = out.get_mut(&id) {
          slot.neighbor_li = Some(Rc::from(adjacency.as_slice()));
        }
      } else if let Some(adjacency) = self.upper.get(level, id) {
        if let Some(slot) = out.get_mut(&id) {
          slot.neighbor_li = Some(adjacency);
        }
      } else {
        key_li.push(self.spec.adjacency_key(level, id)?);
        key_meta_li.push((id, KeyKind::Adjacency));
      }
      key_li.push(self.spec.tombstone_key(id)?);
      key_meta_li.push((id, KeyKind::Tombstone));
    }
    if key_li.is_empty() {
      return Ok(out);
    }
    let value_li = self
      .backend
      .get(GetReq {
        key_li,
        ts: ctx.ts,
        mode: ReadMode::Leader,
        budget: ctx.budget,
        now: Instant::now(),
        request_source: Some(LocalHipStr::from(REQUEST_SOURCE)),
      })
      .await?;
    for ((id, kind), raw) in key_meta_li.into_iter().zip(value_li) {
      let Some(slot) = out.get_mut(&id) else {
        continue;
      };
      match kind {
        KeyKind::Vector => {
          if let Some(raw) = raw {
            let rc: Rc<[f32]> = Rc::from(decode_vector(&raw)?);
            slot.vector = Some(Rc::clone(&rc));
            self.vector_cache.insert(id, rc);
          }
        }
        KeyKind::Adjacency => {
          if let Some(raw) = raw {
            let neighbor_li: Rc<[u64]> = Rc::from(decode_adjacency(&raw)?);
            slot.neighbor_li = Some(Rc::clone(&neighbor_li));
            self.upper.insert(level, id, neighbor_li);
          }
        }
        KeyKind::Tombstone => slot.tombstone = raw.is_some(),
      }
    }
    Ok(out)
  }

  /// Scans one prefix at the request snapshot, collecting at most `limit`.
  async fn scan_prefix(
    &self,
    prefix: &[u8],
    limit: u32,
    ctx: ReadCtx<'_>,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let end = strinc(prefix).unwrap_or_default();
    let mut out = Vec::new();
    let mut cursor = prefix.to_vec();
    let page = limit.clamp(1, SCAN_PAGE);
    loop {
      let pair_li = self
        .scan_page(cursor.clone(), end.clone(), page, ctx)
        .await?;
      let exhausted = pair_li.len() < page as usize;
      let last = pair_li.last().map(|(key, _)| key.clone());
      out.extend(pair_li);
      if exhausted || out.len() >= limit as usize {
        break;
      }
      let Some(mut last) = last else {
        break;
      };
      last.push(0);
      if last <= cursor {
        break;
      }
      cursor = last;
    }
    out.truncate(limit as usize);
    Ok(out)
  }

  /// Scans one page of `[begin, end)` at the request snapshot.
  async fn scan_page(
    &self,
    begin: Vec<u8>,
    end: Vec<u8>,
    limit: u32,
    ctx: ReadCtx<'_>,
  ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    Ok(
      self
        .backend
        .scan(ScanReq {
          begin,
          end,
          limit,
          ts: ctx.ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: false,
          request_source: LocalHipStr::from(REQUEST_SOURCE),
          budget: ctx.budget,
          now: Instant::now(),
        })
        .await?,
    )
  }

  /// Commits mutations read at the request snapshot.
  async fn commit_at(
    &self,
    mutation_li: Vec<MutationEntry>,
    primary: &[u8],
    ctx: ReadCtx<'_>,
  ) -> Result<()> {
    commit_mutation_li_at(
      &self.backend,
      ctx.ts,
      mutation_li,
      primary,
      ctx.budget,
      REQUEST_SOURCE,
    )
    .await?;
    Ok(())
  }

  /// Commits mutations with a freshly allocated start timestamp.
  async fn commit_fresh(
    &self,
    mutation_li: Vec<MutationEntry>,
    primary: &[u8],
    budget: TimeoutBudget,
  ) -> Result<()> {
    commit_mutation_li(&self.backend, mutation_li, primary, budget, REQUEST_SOURCE).await?;
    Ok(())
  }

  /// Immutable configuration with the given vector dimension.
  fn config_of(&self, dim: usize) -> HnswConfig {
    HnswConfig::new(
      self.metric,
      DEFAULT_HNSW_M,
      DEFAULT_HNSW_EF_CONSTRUCTION,
      DEFAULT_HNSW_MAX_LEVEL,
      dim,
    )
  }
}

/// Kind of one graph row in a batched read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyKind {
  Vector,
  Adjacency,
  Tombstone,
}
