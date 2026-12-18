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

use std::{cell::RefCell, time::Instant};

use anydb_base::{TimeoutBudget, cas_backoff_wait};
use anydb_catalog::{autoid_key, commit_mutation_li_at, is_cas_conflict};
use anydb_kv::{GetReq, KvClient, KvError, MutationEntry, ReadMode, TiKvTxn};
use anydb_kv_proto::kvrpcpb::Assertion;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

use super::{KvHnswIndex, REQUEST_SOURCE, ReadCtx};
use crate::{
  error::{Error, Result},
  key::{Handle, hnsw_node_id},
};

/// Legacy probe candidate count kept for the exported symbol.
pub const NODE_PROBE_MAX: u64 = 32;
/// Auto-id domain reserved for HNSW graph node identifiers.
const HNSW_NODE_KIND: u8 = 0xF0;
/// Conditional-update attempts before a node-id conflict is reported.
const ALLOC_RETRY_MAX: u32 = 32;
/// Largest identifier the signed auto-id watermark can represent.
const NODE_ID_MAX: u64 = i64::MAX as u64;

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

/// Candidate node id of one handle at one probe salt.
///
/// Salt zero is the plain [`hnsw_node_id`] hint. Every later salt is a salted
/// hash of the same hint and therefore a deterministic, reproducible
/// alternative.
#[inline]
pub fn probe_node_id(handle: &Handle, salt: u64) -> u64 {
  probe_id(hnsw_node_id(handle), salt)
}

/// Identity of one index namespace for process-local pending bindings.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct PendingScope {
  cluster_id: u64,
  keyspace_id: u32,
  prefix: Vec<u8>,
}

/// Process-local key of one handle awaiting its atomic vector write.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct PendingHandleKey {
  scope: PendingScope,
  space: u8,
  raw: Vec<u8>,
}

/// Process-local key of one node awaiting its atomic mapping write.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct PendingNodeKey {
  scope: PendingScope,
  node: u64,
}

/// One node mapping staged for a write: `(node, space, raw handle bytes)`.
type MappingPair = (u64, HandleSpace, Vec<u8>);

/// Forward mapping rows already seen while staging one batch.
type SeenNodeMap<'a> = HashMap<u64, (HandleSpace, &'a [u8])>;

/// Reverse mapping rows already seen while staging one batch.
type SeenHandleMap<'a> = HashMap<(u8, &'a [u8]), u64>;

/// Pending handle bindings of one thread.
#[derive(Default)]
struct PendingTable {
  by_handle: HashMap<PendingHandleKey, u64>,
  by_node: HashMap<PendingNodeKey, (HandleSpace, Vec<u8>)>,
}

thread_local! {
  /// Bindings staged by [`KvHnswIndex::bind_node`] and not yet committed with a
  /// vector write. A binding is never persisted on its own.
  static PENDING_BIND: RefCell<PendingTable> = RefCell::new(PendingTable::default());
}

impl<B: KvClient> KvHnswIndex<B> {
  /// Resolves the graph node of one handle without reusing another handle's
  /// rows.
  ///
  /// The mapping is not committed here: it is staged and written atomically
  /// with the vector and merge queue rows by the following write, so a rolled
  /// back main-table transaction leaves no mapping key behind. Common handles
  /// receive a monotonic auto-id node so a reused handle never revives a node a
  /// merge is cleaning.
  pub async fn bind_node(&mut self, handle: &Handle, budget: TimeoutBudget) -> Result<u64> {
    let raw = handle.encode_handle();
    if raw.is_empty() {
      return Err(Error::InvalidSpec("empty handle mapping"));
    }
    let space = space_of(handle);
    if let Some(node) = self.node_of_handle(handle, budget).await? {
      let node = self.confirm_binding(node, handle, &raw, budget).await?;
      self.pending_bind(node, space, raw);
      return Ok(node);
    }
    if let Some(node) = self.pending_node_of_handle(space, &raw) {
      return Ok(node);
    }
    let node = match handle {
      Handle::Int(value) => *value as u64,
      Handle::Common(_) => self.alloc_common_node(space, &raw, budget).await?,
    };
    self.pending_bind(node, space, raw);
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
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let space = space_of(handle);
    match self.handle_row_of_node(node, budget).await? {
      Some((existing_space, existing)) if existing_space == space && existing == raw => Ok(node),
      Some(_) => Err(Error::NodeCollision),
      None => Ok(node),
    }
  }

  /// Allocates a monotonic common-handle node id that no other handle owns.
  ///
  /// The cluster auto-id watermark yields the next identifier; a candidate
  /// claimed by an integer handle or an in-flight binding is skipped, so no
  /// fixed probe budget can ever be exhausted.
  async fn alloc_common_node(
    &self,
    space: HandleSpace,
    raw: &[u8],
    budget: TimeoutBudget,
  ) -> Result<u64> {
    loop {
      let candidate = self.alloc_node_seq(budget).await?;
      if self.pending_node_exists(candidate) {
        continue;
      }
      let ts = self.backend.tso().await?;
      let handle_key = self.handle_key(candidate);
      match self
        .get_row_at(&handle_key, ts, budget)
        .await?
      {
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

  /// Reserves one identifier from the cluster auto-id watermark of this index.
  async fn alloc_node_seq(&self, budget: TimeoutBudget) -> Result<u64> {
    let key = self.node_seq_key();
    for attempt in 0..ALLOC_RETRY_MAX {
      let start_ts = self.backend.tso().await?;
      let seen = self.get_row_at(&key, start_ts, budget).await?;
      let current = match seen.as_deref() {
        Some(raw) => decode_seq(raw)?,
        None => 0,
      };
      if current >= NODE_ID_MAX {
        return Err(Error::IdOverflow);
      }
      let candidate = current + 1;
      let assertion = if seen.is_some() {
        Assertion::Exist
      } else {
        Assertion::NotExist
      };
      let mutation = MutationEntry::put(&key, &(candidate as i64).to_be_bytes())
        .with_assertion(assertion);
      match commit_mutation_li_at(
        &self.backend,
        start_ts,
        vec![mutation],
        &key,
        budget,
        REQUEST_SOURCE,
      )
      .await
      {
        Ok(_) => return Ok(candidate),
        Err(err) if is_cas_conflict(&err) && attempt + 1 < ALLOC_RETRY_MAX => {
          wait_retry(attempt, budget).await?;
        }
        Err(err) => return Err(err.into()),
      }
    }
    Err(Error::Kv(KvError::Conflict))
  }

  /// Persists the node-to-handle and handle-to-node mapping pair.
  ///
  /// A node that already names another handle, and a handle that already names
  /// another node, are both rejected: silently rewriting either row would let
  /// one row's inserts overwrite or delete another row's graph node.
  pub async fn put_handle(
    &mut self,
    node: u64,
    handle: &Handle,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let raw = handle.encode_handle();
    if raw.is_empty() {
      return Err(Error::InvalidSpec("empty handle mapping"));
    }
    let ts = self.backend.tso().await?;
    let mut mutation_li = Vec::with_capacity(2);
    let pair_li = [(node, space_of(handle), raw)];
    self
      .stage_mapping_li(&pair_li, ts, budget, &mut mutation_li)
      .await?;
    let handle_key = self.handle_key(node);
    self
      .commit_at(mutation_li, &handle_key, ReadCtx::read(ts, budget))
      .await?;
    Ok(())
  }

  /// Stages both mapping rows of every pending node into a vector write.
  ///
  /// The rows are validated at the same snapshot timestamp as the rest of the
  /// write and added to the same mutation list, so mapping, vector and queue
  /// rows commit or roll back together.
  pub(super) async fn stage_pending_mapping_li(
    &self,
    node_li: &[u64],
    ts: u64,
    budget: TimeoutBudget,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let pair_li = self.pending_handle_li(node_li);
    self
      .stage_mapping_li(&pair_li, ts, budget, mutation_li)
      .await
  }

  /// Stages pending mapping writes inside a caller-owned transaction.
  pub(super) async fn stage_pending_mapping_in_txn<C: KvClient + Clone + 'static>(
    &self,
    txn: &mut TiKvTxn<C>,
    node: u64,
  ) -> Result<()> {
    let Some((space, raw)) = self.pending_handle_of_node(node) else {
      return Ok(());
    };
    let handle_key = self.handle_key(node);
    let reverse_key = self.reverse_key_raw(space, &raw);
    let forward = match txn.get(&handle_key).await? {
      Some(stored) => Some(decode_forward(&stored)?),
      None => None,
    };
    if forward
      .as_ref()
      .is_some_and(|(existing_space, existing)| *existing_space != space || existing != &raw)
    {
      return Err(Error::NodeCollision);
    }
    let reverse = decode_node(txn.get(&reverse_key).await?)?;
    if reverse.is_some_and(|existing| existing != node) {
      return Err(Error::NodeCollision);
    }
    let mut forward_value = Vec::with_capacity(1 + raw.len());
    forward_value.push(space.code());
    forward_value.extend_from_slice(&raw);
    txn.put(&handle_key, &forward_value)?;
    txn.put(&reverse_key, &node.to_be_bytes())?;
    Ok(())
  }

  /// Stages mapping mutations for explicit `(node, space, raw)` pairs.
  async fn stage_mapping_li(
    &self,
    pair_li: &[MappingPair],
    ts: u64,
    budget: TimeoutBudget,
    mutation_li: &mut Vec<MutationEntry>,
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
    let value_li = self
      .backend
      .get(GetReq {
        key_li,
        ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(LocalHipStr::from(REQUEST_SOURCE)),
      })
      .await?;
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
      mutation_li.push(MutationEntry::put(&self.handle_key(*node), &forward_value));
      mutation_li.push(MutationEntry::put(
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
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<MutationEntry>> {
    if node_li.is_empty() {
      return Ok(Vec::new());
    }
    let key_li: Vec<Vec<u8>> = node_li.iter().map(|&node| self.handle_key(node)).collect();
    let value_li = self
      .backend
      .get(GetReq {
        key_li,
        ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(LocalHipStr::from(REQUEST_SOURCE)),
      })
      .await?;
    let mut out = Vec::new();
    for (&node, raw) in node_li.iter().zip(value_li) {
      let Some(raw) = raw else {
        continue;
      };
      let (space, handle_raw) = decode_forward(&raw)?;
      out.push(MutationEntry::delete(&self.handle_key(node)));
      out.push(MutationEntry::delete(
        &self.reverse_key_raw(space, &handle_raw),
      ));
    }
    Ok(out)
  }

  /// Key of the durable node-id watermark of this index.
  fn node_seq_key(&self) -> Vec<u8> {
    autoid_key(
      0,
      0,
      HNSW_NODE_KIND,
      self.spec.phys_table_id as u64,
      ihash::hash64(&self.prefix),
    )
  }

  /// Reads one row at an explicit snapshot timestamp.
  async fn get_row_at(
    &self,
    key: &[u8],
    ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Option<Vec<u8>>> {
    let value_li = self
      .backend
      .get(GetReq {
        key_li: vec![key.to_vec()],
        ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some(LocalHipStr::from(REQUEST_SOURCE)),
      })
      .await?;
    Ok(value_li.into_iter().next().flatten())
  }

  /// Clears pending bindings whose nodes were committed by this writer.
  pub(super) fn clear_pending_node_li(&self, node_li: &[u64]) {
    let scope = self.pending_scope();
    PENDING_BIND.with(|cell| {
      let mut table = cell.borrow_mut();
      for &node in node_li {
        let node_key = PendingNodeKey {
          scope: scope.clone(),
          node,
        };
        if let Some((space, raw)) = table.by_node.remove(&node_key) {
          let handle_key = PendingHandleKey {
            scope: scope.clone(),
            space: space.code(),
            raw,
          };
          if table.by_handle.get(&handle_key) == Some(&node) {
            table.by_handle.remove(&handle_key);
          }
        }
      }
    });
  }

  /// Scope identity shared by every pending entry of this index.
  fn pending_scope(&self) -> PendingScope {
    PendingScope {
      cluster_id: self.backend.cluster_id(),
      keyspace_id: self.backend.keyspace().id().get(),
      prefix: self.prefix.clone(),
    }
  }

  /// Records one pending handle binding on this thread.
  fn pending_bind(&self, node: u64, space: HandleSpace, raw: Vec<u8>) {
    let scope = self.pending_scope();
    let handle_key = PendingHandleKey {
      scope: scope.clone(),
      space: space.code(),
      raw: raw.clone(),
    };
    let node_key = PendingNodeKey { scope, node };
    PENDING_BIND.with(|cell| {
      let mut table = cell.borrow_mut();
      if let Some(old_node) = table.by_handle.insert(handle_key.clone(), node)
        && old_node != node
      {
        let old_key = PendingNodeKey {
          scope: handle_key.scope.clone(),
          node: old_node,
        };
        if table
          .by_node
          .get(&old_key)
          .is_some_and(|(s, r)| s.code() == handle_key.space && r == &handle_key.raw)
        {
          table.by_node.remove(&old_key);
        }
      }
      if let Some((old_space, old_raw)) = table.by_node.insert(node_key, (space, raw))
        && (old_space != space || old_raw != handle_key.raw)
      {
        let old_key = PendingHandleKey {
          scope: handle_key.scope.clone(),
          space: old_space.code(),
          raw: old_raw,
        };
        if table.by_handle.get(&old_key) == Some(&node) {
          table.by_handle.remove(&old_key);
        }
      }
    });
  }

  /// Pending node of one handle, when this thread has bound it but not written.
  fn pending_node_of_handle(&self, space: HandleSpace, raw: &[u8]) -> Option<u64> {
    let scope = self.pending_scope();
    let key = PendingHandleKey {
      scope,
      space: space.code(),
      raw: raw.to_vec(),
    };
    PENDING_BIND.with(|cell| cell.borrow().by_handle.get(&key).copied())
  }

  /// Pending `(space, handle)` of one node.
  fn pending_handle_of_node(&self, node: u64) -> Option<(HandleSpace, Vec<u8>)> {
    let scope = self.pending_scope();
    let key = PendingNodeKey { scope, node };
    PENDING_BIND.with(|cell| cell.borrow().by_node.get(&key).cloned())
  }

  /// Pending bindings for a batch of nodes.
  fn pending_handle_li(&self, node_li: &[u64]) -> Vec<MappingPair> {
    let scope = self.pending_scope();
    PENDING_BIND.with(|cell| {
      let table = cell.borrow();
      node_li
        .iter()
        .filter_map(|&node| {
          let key = PendingNodeKey {
            scope: scope.clone(),
            node,
          };
          table
            .by_node
            .get(&key)
            .map(|(space, raw)| (node, *space, raw.clone()))
        })
        .collect()
    })
  }

  /// Whether one node already has an in-flight binding on this thread.
  fn pending_node_exists(&self, node: u64) -> bool {
    let scope = self.pending_scope();
    let key = PendingNodeKey { scope, node };
    PENDING_BIND.with(|cell| cell.borrow().by_node.contains_key(&key))
  }
}

/// Sleeps one retry delay for a conflicting internal write.
pub(super) async fn wait_retry(attempt: u32, budget: TimeoutBudget) -> Result<()> {
  cas_backoff_wait(attempt, budget).await.map_err(|err| match err {
    anydb_base::Error::Timeout(kind) => Error::Kv(KvError::Timeout(kind)),
    _ => Error::Kv(KvError::Conflict),
  })
}

/// Splits one forward mapping row into its space byte and handle bytes.
fn decode_forward(raw: &[u8]) -> Result<(HandleSpace, Vec<u8>)> {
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

/// Salted node-id candidate of one hash hint.
#[inline]
fn probe_id(base: u64, salt: u64) -> u64 {
  if salt == 0 {
    return base;
  }
  let mut seed = [0_u8; 16];
  seed[..8].copy_from_slice(&base.to_be_bytes());
  seed[8..].copy_from_slice(&salt.to_be_bytes());
  ihash::hash64(&seed)
}
