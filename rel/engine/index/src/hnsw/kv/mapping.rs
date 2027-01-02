//! Handle-to-node mapping and collision-free graph addressing.
//!
//! A graph node is a `u64`, but a clustered common handle is an arbitrary byte
//! string, so [`hnsw_node_id`] can only hash it. Two different handles may
//! therefore share one hint, and a graph that trusted the hint would overwrite
//! or delete the wrong row. This module keeps the persisted mapping
//! (`node -> handle` and `handle -> node`) authoritative: common handles receive
//! a monotonic identifier from the cluster auto-id sequence, and every mapping
//! write refuses to steal a node another handle already owns.
//!
//! Mapping rows are staged into the same transaction as the vector and pending
//! merge rows, so a rolled-back write never leaks a mapping key and a merge
//! cleaning a tombstone can never delete a mapping that a concurrent reinsert
//! still needs.
//!
//! A mapping row also records the handle space (integer or common). The two
//! spaces can encode to the very same bytes, because a single-column integer
//! common handle uses the same comparable `i64` form as an integer handle, so
//! the space byte is what keeps their identities apart.

use anydb_base::{Error as AnydbBaseError, TimeoutBudget, hio_ctrl::cas_backoff_wait};
use anydb_catalog::{CatalogMutation, is_cas_conflict};
use anydb_spi_kv::{KvErr, KvStore, KvTxn, WriteCond};
use hlc_clock::HlcTs;
use ihash::{HashMap, HashMapExt};

use super::KvHnswIndex;
use crate::{
  error::{Error, Result},
  hnsw::codec::SEQ_TAG,
  key::Handle,
};

/// Conditional-update attempts before a node-id conflict is reported.
const ALLOC_RETRY_MAX: u32 = 32;
/// Largest identifier the signed auto-id watermark can represent.
const NODE_ID_MAX: u64 = i64::MAX as u64;
/// Number of common-handle node identifiers reserved per `SEQ_TAG` CAS round trip.
const NODE_SEQ_BATCH: u64 = 256;

/// Handle namespace recorded by every mapping row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HandleSpace {
  /// Integer primary key, addressed by its two's-complement bit pattern.
  Int,
  /// Common clustered handle, addressed by a monotonically allocated node id.
  Common,
}

impl HandleSpace {
  /// Stable wire code of one space.
  #[inline]
  pub(super) const fn code(self) -> u8 {
    match self {
      Self::Int => 0,
      Self::Common => 1,
    }
  }

  /// Decodes a persisted space code.
  #[inline]
  pub(super) const fn from_code(raw: u8) -> Option<Self> {
    match raw {
      0 => Some(Self::Int),
      1 => Some(Self::Common),
      _ => None,
    }
  }
}

/// Space of one handle.
#[inline]
pub(super) fn space_of(handle: &Handle) -> HandleSpace {
  match handle {
    Handle::Int(_) => HandleSpace::Int,
    Handle::Common(_) => HandleSpace::Common,
  }
}

/// One node mapping staged for a write: `(node, space, raw handle bytes)`.
type MappingPair = (u64, HandleSpace, Vec<u8>);

/// Forward mapping rows already seen while staging one batch.
type SeenNodeMap<'a> = HashMap<u64, (HandleSpace, &'a [u8])>;

/// Reverse mapping rows already seen while staging one batch.
type SeenHandleMap<'a> = HashMap<(u8, &'a [u8]), u64>;

/// Handle bindings staged by [`KvHnswIndex::bind_node`] for the next write.
///
/// The table lives on the index rather than in thread-local storage, and every
/// committed vector write clears its own nodes, so a dropped index releases
/// every uncommitted binding and no binding can outlive its index.
#[derive(Default)]
pub(super) struct PendingBind {
  by_handle: HashMap<(u8, Vec<u8>), u64>,
  by_node: HashMap<u64, (HandleSpace, Vec<u8>)>,
  /// Half-open locally reserved common-handle node-id window `[seq_cur, seq_end)`.
  seq_cur: u64,
  seq_end: u64,
}

impl PendingBind {
  /// Resets any locally cached sequence window (for example after changing prefix).
  pub(super) fn reset_seq(&mut self) {
    self.seq_cur = 0;
    self.seq_end = 0;
  }

  /// Whether no uncommitted handle bindings remain staged.
  pub(super) fn is_empty(&self) -> bool {
    self.by_handle.is_empty() && self.by_node.is_empty()
  }

  /// Takes the next locally cached common-handle node identifier, if any remain.
  fn take_seq(&mut self) -> Option<u64> {
    if self.seq_cur < self.seq_end {
      let id = self.seq_cur;
      self.seq_cur += 1;
      Some(id)
    } else {
      None
    }
  }

  /// Installs a newly reserved `(seq_cur, seq_end)` window from KV CAS.
  fn install_seq_window(&mut self, cur: u64, end: u64) {
    self.seq_cur = cur;
    self.seq_end = end;
  }
  /// Records one binding, removing any stale reverse entry it replaces.
  fn insert(&mut self, node: u64, space: HandleSpace, raw: Vec<u8>) {
    let handle_key = (space.code(), raw.clone());
    if let Some(old_node) = self.by_handle.insert(handle_key.clone(), node)
      && old_node != node
      && self
        .by_node
        .get(&old_node)
        .is_some_and(|(old_space, old_raw)| old_space.code() == handle_key.0 && old_raw == &raw)
    {
      self.by_node.remove(&old_node);
    }
    if let Some((old_space, old_raw)) = self.by_node.insert(node, (space, raw))
      && (old_space != space || old_raw != handle_key.1)
    {
      let old_key = (old_space.code(), old_raw);
      if self.by_handle.get(&old_key) == Some(&node) {
        self.by_handle.remove(&old_key);
      }
    }
  }

  /// Pending node of one handle, when this index has bound it but not written.
  fn node_of_handle(&self, space: HandleSpace, raw: &[u8]) -> Option<u64> {
    self.by_handle.get(&(space.code(), raw.to_vec())).copied()
  }

  /// Pending bindings for a batch of nodes.
  fn handle_li(&self, node_li: &[u64]) -> Vec<MappingPair> {
    node_li
      .iter()
      .filter_map(|&node| {
        self
          .by_node
          .get(&node)
          .map(|(space, raw)| (node, *space, raw.clone()))
      })
      .collect()
  }

  /// Whether one node already has an in-flight binding.
  fn node_exists(&self, node: u64) -> bool {
    self.by_node.contains_key(&node)
  }

  /// Drops the bindings whose nodes were committed by this writer.
  fn clear_node_li(&mut self, node_li: &[u64]) {
    for &node in node_li {
      if let Some((space, raw)) = self.by_node.remove(&node)
        && self.by_handle.get(&(space.code(), raw.clone())) == Some(&node)
      {
        self.by_handle.remove(&(space.code(), raw));
      }
    }
  }
}

impl<B: KvStore> KvHnswIndex<B> {
  /// Resolves the graph node of one handle without reusing another handle's
  /// rows.
  ///
  /// The mapping is not committed here: it is staged and written atomically
  /// with the vector and merge queue rows by the following write, so a rolled
  /// back main-table transaction leaves no mapping key behind. Common handles
  /// receive a monotonic auto-id node so a reused handle never revives a node a
  /// merge is cleaning.
  pub async fn bind_node(&mut self, handle: &Handle, budget: TimeoutBudget) -> Result<u64> {
    let deadline = budget.effective_deadline_checked()?;
    let txn = self.backend.begin(deadline).await?;
    let ts = txn.start_ts();
    let _ = txn.rollback().await;
    self.bind_node_at(handle, ts, budget).await
  }

  /// Resolves the graph node of one handle at an explicit snapshot timestamp.
  pub async fn bind_node_at(
    &mut self,
    handle: &Handle,
    ts: HlcTs,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    self.clear_observed();
    let raw = handle.encode_handle();
    if raw.is_empty() {
      return Err(Error::InvalidSpec("empty handle mapping"));
    }
    let space = space_of(handle);
    if let Some(node) = self.node_of_handle_at(handle, ts, budget).await? {
      let node = self.confirm_binding(node, handle, &raw, ts, budget).await?;
      self.pending_bind.insert(node, space, raw);
      return Ok(node);
    }
    if let Some(node) = self.pending_bind.node_of_handle(space, &raw) {
      return Ok(node);
    }
    let node = match handle {
      Handle::Int(value) => *value as u64,
      Handle::Common(_) => self.alloc_common_node(space, &raw, ts, budget).await?,
    };
    self.pending_bind.insert(node, space, raw);
    Ok(node)
  }

  /// Verifies that the reverse mapping of `handle` agrees with its forward row.
  ///
  /// A reverse row without a forward row is a half-written pair from an earlier
  /// commit; the reverse row is authoritative for this handle, so the pending
  /// write repairs the forward row in place instead of allocating a second
  /// node. A forward row naming another handle is a genuine conflict and is
  /// never overwritten.
  async fn confirm_binding(
    &self,
    node: u64,
    handle: &Handle,
    raw: &[u8],
    ts: HlcTs,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let space = space_of(handle);
    let Some(stored) = self
      .get_row_at(&self.handle_key(node), Some(ts), budget)
      .await?
    else {
      return Ok(node);
    };
    let (existing_space, existing) = decode_forward(&stored)?;
    if existing_space == space && existing == raw {
      Ok(node)
    } else {
      Err(Error::NodeCollision)
    }
  }

  /// Allocates a monotonic common-handle node id that no other handle owns.
  ///
  /// The cluster auto-id watermark yields the next identifier; a candidate
  /// claimed by an integer handle or an in-flight binding is skipped, so no
  /// fixed probe budget can ever be exhausted.
  async fn alloc_common_node(
    &mut self,
    space: HandleSpace,
    raw: &[u8],
    ts: HlcTs,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    loop {
      let candidate = self.alloc_node_seq(budget).await?;
      if self.pending_bind.node_exists(candidate) {
        continue;
      }
      let handle_key = self.handle_key(candidate);
      match self.get_row_at(&handle_key, Some(ts), budget).await? {
        Some(stored) => {
          let (existing_space, existing) = decode_forward(&stored)?;
          if existing_space == space && existing == raw {
            return Ok(candidate);
          }
        }
        None => return Ok(candidate),
      }
    }
  }

  /// Reserves identifiers in bounded windows from the index's `SEQ_TAG` watermark,
  /// eliminating per-insert single-key CAS contention for `CommonHandle` tables.
  async fn alloc_node_seq(&mut self, budget: TimeoutBudget) -> Result<u64> {
    if let Some(id) = self.pending_bind.take_seq() {
      return Ok(id);
    }
    let key = self.node_seq_key();
    for attempt in 0..ALLOC_RETRY_MAX {
      self.clear_observed();
      let deadline = budget.effective_deadline_checked()?;
      let txn = self.backend.begin(deadline).await?;
      let start_ts = txn.start_ts();
      let seen = match self.get_row_at(&key, Some(start_ts), budget).await {
        Ok(seen) => seen,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      let current = match seen.as_deref() {
        Some(raw) => match decode_seq(raw) {
          Ok(v) => v,
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(err);
          }
        },
        None => 0,
      };
      if current >= NODE_ID_MAX {
        let _ = txn.rollback().await;
        return Err(Error::IdOverflow);
      }
      let first = current + 1;
      let batch_end = current.saturating_add(NODE_SEQ_BATCH).min(NODE_ID_MAX);
      let cond = if seen.is_some() {
        WriteCond::IfPresent
      } else {
        WriteCond::IfAbsent
      };
      let mutation = CatalogMutation::put(&key, &(batch_end as i64).to_be_bytes()).with_cond(cond);
      match self.commit_txn_at(txn, vec![mutation], budget).await {
        Ok(()) => {
          self
            .pending_bind
            .install_seq_window(first + 1, batch_end + 1);
          return Ok(first);
        }
        Err(err)
          if matches!(&err, Error::Kv(kv) if is_cas_conflict(kv))
            && attempt + 1 < ALLOC_RETRY_MAX =>
        {
          wait_retry(attempt, budget).await?;
        }
        Err(err) => return Err(err),
      }
    }
    Err(Error::Kv(KvErr::Conflict))
  }

  /// Stages both mapping rows of every pending node into a vector write.
  ///
  /// The rows are validated at the same snapshot timestamp as the rest of the
  /// write and added to the same mutation list, so mapping, vector and queue
  /// rows commit or roll back together.
  pub(super) async fn stage_pending_mapping_li(
    &self,
    node_li: &[u64],
    ts: HlcTs,
    budget: TimeoutBudget,
    mutation_li: &mut Vec<CatalogMutation>,
  ) -> Result<()> {
    let pair_li = self.pending_bind.handle_li(node_li);
    self
      .stage_mapping_li(&pair_li, ts, budget, mutation_li)
      .await
  }

  /// Stages mapping mutations for explicit `(node, space, raw)` pairs.
  async fn stage_mapping_li(
    &self,
    pair_li: &[MappingPair],
    ts: HlcTs,
    budget: TimeoutBudget,
    mutation_li: &mut Vec<CatalogMutation>,
  ) -> Result<()> {
    if pair_li.is_empty() {
      return Ok(());
    }
    let mut key_li = Vec::with_capacity(pair_li.len() * 2);
    for (node, space, raw) in pair_li {
      if raw.is_empty() {
        return Err(Error::InvalidSpec("empty handle mapping"));
      }
      key_li.push(self.handle_key(*node));
      key_li.push(self.reverse_key_raw(*space, raw));
    }
    let value_li = self.batch_get_at(&key_li, Some(ts), budget).await?;
    let mut value_li = value_li.into_iter();
    let mut seen_node: SeenNodeMap<'_> = HashMap::with_capacity(pair_li.len());
    let mut seen_handle: SeenHandleMap<'_> = HashMap::with_capacity(pair_li.len());
    for (node, space, raw) in pair_li {
      let forward = value_li.next().flatten();
      let reverse = value_li.next().flatten();
      if let Some(previous) = seen_node.insert(*node, (*space, raw.as_slice()))
        && previous != (*space, raw.as_slice())
      {
        return Err(Error::NodeCollision);
      }
      if let Some(previous) = seen_handle.insert((space.code(), raw.as_slice()), *node)
        && previous != *node
      {
        return Err(Error::NodeCollision);
      }
      if let Some(stored) = forward {
        let (existing_space, existing) = decode_forward(&stored)?;
        if existing_space != *space || existing.as_slice() != raw.as_slice() {
          return Err(Error::NodeCollision);
        }
      }
      let reverse = decode_node(reverse)?;
      if reverse.is_some_and(|existing| existing != *node) {
        return Err(Error::NodeCollision);
      }
      let mut forward_value = Vec::with_capacity(1 + raw.len());
      forward_value.push(space.code());
      forward_value.extend_from_slice(raw);
      mutation_li.push(CatalogMutation::put(
        &self.handle_key(*node),
        &forward_value,
      ));
      mutation_li.push(CatalogMutation::put(
        &self.reverse_key_raw(*space, raw),
        &node.to_be_bytes(),
      ));
    }
    Ok(())
  }

  /// Stages deletion of both mapping rows of every node the merge cleans.
  ///
  /// A tombstoned node leaves the graph inside the merge commit, so its mapping
  /// pair must not survive it: a stale reverse row would bind a later writer of
  /// the same handle to a dead node address. A node without a forward row (an
  /// already unbound node) contributes nothing, so the staged list is exact and
  /// re-running the merge writes nothing twice.
  pub(super) async fn unbind_mapping_li(
    &self,
    node_li: &[u64],
    ts: HlcTs,
    budget: TimeoutBudget,
  ) -> Result<Vec<CatalogMutation>> {
    if node_li.is_empty() {
      return Ok(Vec::new());
    }
    let key_li: Vec<Vec<u8>> = node_li.iter().map(|&node| self.handle_key(node)).collect();
    let value_li = self.batch_get_at(&key_li, Some(ts), budget).await?;
    let mut out = Vec::new();
    for (&node, raw) in node_li.iter().zip(value_li) {
      let Some(raw) = raw else {
        continue;
      };
      let (space, handle_raw) = decode_forward(&raw)?;
      let reverse_key = self.reverse_key_raw(space, &handle_raw);
      out.push(CatalogMutation::delete(&self.handle_key(node)));
      self.observe_existing_width(&reverse_key, 8);
      out.push(CatalogMutation::delete(&reverse_key));
    }
    Ok(out)
  }

  /// Key of the durable node-id watermark scoped under this index prefix.
  fn node_seq_key(&self) -> Vec<u8> {
    self.tag_key(SEQ_TAG)
  }

  /// Clears pending bindings whose nodes were committed by this writer.
  pub(super) fn clear_pending_node_li(&mut self, node_li: &[u64]) {
    self.pending_bind.clear_node_li(node_li);
  }
}

/// Sleeps one retry delay for a conflicting internal write.
pub(super) async fn wait_retry(attempt: u32, budget: TimeoutBudget) -> Result<()> {
  cas_backoff_wait(attempt, budget.effective_deadline())
    .await
    .map_err(|err| match budget.backoff_error(err) {
      AnydbBaseError::Timeout(_) => Error::Kv(KvErr::LockTimeout),
      _ => Error::Kv(KvErr::Conflict),
    })
}

/// Splits one forward mapping row into its space byte and handle bytes.
pub(super) fn decode_forward(raw: &[u8]) -> Result<(HandleSpace, Vec<u8>)> {
  let (&code, rest) = raw
    .split_first()
    .ok_or(Error::CorruptEntry("hnsw handle mapping space"))?;
  let space =
    HandleSpace::from_code(code).ok_or(Error::CorruptEntry("hnsw handle mapping space"))?;
  Ok((space, rest.to_vec()))
}

/// Decodes one reverse mapping row into its node identifier.
fn decode_node(raw: Option<Vec<u8>>) -> Result<Option<u64>> {
  raw
    .map(|raw| {
      raw
        .as_slice()
        .try_into()
        .map(u64::from_be_bytes)
        .map_err(|_| Error::CorruptEntry("hnsw reverse mapping width"))
    })
    .transpose()
}

/// Decodes one durable node-id watermark.
fn decode_seq(raw: &[u8]) -> Result<u64> {
  let bytes: [u8; 8] = raw
    .try_into()
    .map_err(|_| Error::CorruptEntry("hnsw node sequence width"))?;
  let value = i64::from_be_bytes(bytes);
  u64::try_from(value).map_err(|_| Error::CorruptEntry("hnsw node sequence negative"))
}
