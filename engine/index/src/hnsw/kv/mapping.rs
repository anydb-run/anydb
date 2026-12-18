//! Handle-to-node mapping and collision-free graph addressing.
//!
//! A graph node is a `u64`, but a clustered common handle is an arbitrary byte
//! string, so [`hnsw_node_id`] can only hash it. Two different handles may
//! therefore share one hint, and a graph that trusted the hint would overwrite
//! or delete the wrong row. This module keeps the persisted mapping
//! (`node -> handle` and `handle -> node`) authoritative: a bind re-hashes a
//! colliding hint until it finds a free node, and every mapping write refuses to
//! steal a node another handle already owns.
//!
//! A mapping row also records the handle space (integer or common). The two
//! spaces can encode to the very same bytes, because a single-column integer
//! common handle uses the same comparable `i64` form as an integer handle, so
//! the space byte is what keeps their identities apart.

use std::time::Instant;

use anydb_base::TimeoutBudget;
use anydb_kv::{GetReq, KvClient, MutationEntry, ReadMode};
use hipstr::LocalHipStr;

use super::{KvHnswIndex, REQUEST_SOURCE, ReadCtx};
use crate::{
  error::{Error, Result},
  key::{Handle, hnsw_node_id},
};

/// Number of node-id probes one common handle may try before failing.
pub const NODE_PROBE_MAX: u64 = 32;

/// Handle namespace recorded by every mapping row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandleSpace {
  /// Integer primary key, addressed by its two's-complement bit pattern.
  Int,
  /// Common clustered handle, addressed by a hash hint plus a probe salt.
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

/// Current mapping pair of one node and handle, read at one timestamp.
struct MappingPair {
  /// Snapshot every row of the pair was read at.
  ts: u64,
  /// Space and bytes currently mapped to the node.
  forward: Option<(HandleSpace, Vec<u8>)>,
  /// Node currently mapped to the handle.
  reverse: Option<u64>,
}

impl<B: KvClient> KvHnswIndex<B> {
  /// Resolves the graph node of one handle without reusing another handle's
  /// rows.
  ///
  /// An integer handle keeps its primary-key bit pattern because callers decode
  /// a search result back to the row through that value. A common handle has no
  /// such identity, so [`hnsw_node_id`] is only a hint: the persisted mapping is
  /// authoritative and a hint another handle already owns is re-hashed until a
  /// free node is found. The pair is written in one commit, so a later update or
  /// delete of the same row always reaches this exact node.
  pub async fn bind_node(&mut self, handle: &Handle, budget: TimeoutBudget) -> Result<u64> {
    let raw = handle.encode_handle();
    if let Some(node) = self.node_of_handle(handle, budget).await? {
      return self.confirm_binding(node, handle, &raw, budget).await;
    }
    let node = match handle {
      Handle::Int(value) => *value as u64,
      Handle::Common(_) => self.probe_free_node(handle, &raw, budget).await?,
    };
    self.put_handle(node, handle, budget).await?;
    Ok(node)
  }

  /// Verifies that the reverse mapping of `handle` agrees with its forward row.
  ///
  /// A reverse row without a forward row is a half-written pair from an earlier
  /// commit; the reverse row is authoritative for this handle, so the forward
  /// row is repaired in place instead of allocating a second node. A forward
  /// row naming another handle is a genuine conflict and is never overwritten.
  async fn confirm_binding(
    &mut self,
    node: u64,
    handle: &Handle,
    raw: &[u8],
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let space = space_of(handle);
    match self.handle_row_of_node(node, budget).await? {
      Some((existing_space, existing)) if existing_space == space && existing == raw => Ok(node),
      Some(_) => Err(Error::NodeCollision),
      None => {
        self.put_handle(node, handle, budget).await?;
        Ok(node)
      }
    }
  }

  /// Finds a node no other handle owns for one common handle.
  ///
  /// Integer handles are addressed by their primary-key bit pattern and can
  /// never be re-hashed, so a candidate already claimed by an integer handle is
  /// always skipped. The integer bit pattern covers the whole `u64` domain, so
  /// range alone cannot prove that an unclaimed candidate will never be wanted
  /// by a future integer row; the space byte in the forward row makes that case
  /// a reported [`Error::NodeCollision`] instead of a silent overwrite.
  /// Exhausting every candidate stays a recoverable
  /// [`Error::NodeProbeExhausted`].
  async fn probe_free_node(
    &self,
    handle: &Handle,
    raw: &[u8],
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let ts = self.backend.tso().await?;
    for salt in 0..NODE_PROBE_MAX {
      let candidate = probe_node_id(handle, salt);
      let key_li = vec![self.handle_key(candidate)];
      let mut value_li = self
        .backend
        .get(GetReq {
          key_li,
          ts,
          mode: ReadMode::Leader,
          budget,
          now: Instant::now(),
          request_source: Some(LocalHipStr::from(REQUEST_SOURCE)),
        })
        .await?
        .into_iter();
      let forward = value_li.next().flatten();
      match forward.map(|raw| decode_forward(&raw)).transpose()? {
        Some((space, existing)) if space == space_of(handle) && existing == raw => {
          return Ok(candidate);
        }
        // Occupied by another handle. An integer handle cannot be re-hashed, so
        // its node stays reserved and this common handle tries the next salt.
        Some(_) => {}
        None => return Ok(candidate),
      }
    }
    self
      .probe_exhausted_n
      .set(self.probe_exhausted_n.get().saturating_add(1));
    Err(Error::NodeProbeExhausted {
      probe_n: NODE_PROBE_MAX,
    })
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
    let space = space_of(handle);
    let pair = self.mapping_pair(node, handle, budget).await?;
    if pair
      .forward
      .as_ref()
      .is_some_and(|(existing_space, existing)| *existing_space != space || existing != &raw)
      || pair.reverse.is_some_and(|existing| existing != node)
    {
      return Err(Error::NodeCollision);
    }
    let mut forward = Vec::with_capacity(1 + raw.len());
    forward.push(space.code());
    forward.extend_from_slice(&raw);
    let handle_key = self.handle_key(node);
    let reverse_key = self.reverse_key(handle);
    self
      .commit_at(
        vec![
          MutationEntry::put(&handle_key, &forward),
          MutationEntry::put(&reverse_key, &node.to_be_bytes()),
        ],
        &handle_key,
        ReadCtx::read(pair.ts, budget),
      )
      .await?;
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

  /// Reads both rows of one mapping pair at a single timestamp.
  async fn mapping_pair(
    &self,
    node: u64,
    handle: &Handle,
    budget: TimeoutBudget,
  ) -> Result<MappingPair> {
    let ts = self.backend.tso().await?;
    let key_li = vec![self.handle_key(node), self.reverse_key(handle)];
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
    let forward = value_li
      .next()
      .flatten()
      .map(|raw| decode_forward(&raw))
      .transpose()?;
    let reverse = decode_node(value_li.next().flatten())?;
    Ok(MappingPair {
      ts,
      forward,
      reverse,
    })
  }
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
