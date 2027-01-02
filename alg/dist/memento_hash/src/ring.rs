//! Arbitrary-`NodeId` routing ring built on [`MementoHash`].

use icode::{Decode, Encode};
use ihash::{HashMap, HashMapExt};

use crate::{
  error::{Error, Result},
  memento::{MementoHash, MementoSnapshot},
  types::{NodeId, ShardId},
};

/// Complete serializable snapshot of a [`NodeRing`] including active slot assignments.
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
#[icode(default)]
pub struct NodeRingSnapshot {
  /// Underlying MementoHash capacity and LIFO replacement chain.
  pub engine: MementoSnapshot,
  /// Active node identifiers ordered by ascending active bucket index.
  pub slot_li: Vec<NodeId>,
}

/// Consistent hashing ring mapping keys and shards onto arbitrary [`NodeId`] values.
///
/// Design boundary (`CS1_43`): `NodeRing` intentionally assigns exactly one slot per
/// active `NodeId` to preserve division-free `fast_range32` lookup, minimal LIFO churn,
/// and compact `NodeRingSnapshot` encoding without duplicate-node virtual-slot bloat.
/// Heterogeneous capacity or fault-domain weighted placement is handled by upper-layer
/// bucket tables and shard/prefix overrides rather than inflating `NodeRing` slots.
#[derive(Debug, Clone)]
pub struct NodeRing {
  engine: MementoHash,
  slot_to_node: Vec<NodeId>,
  node_to_slot: HashMap<NodeId, u32>,
}

impl NodeRing {
  /// Constructs a ring from a non-empty list of unique nodes.
  ///
  /// Input nodes are sorted before slot assignment so independent peers build
  /// identical rings from the same active membership set.
  pub fn new(init_node_li: &[NodeId]) -> Result<Self> {
    if init_node_li.is_empty() {
      return Err(Error::EmptyRing);
    }
    let mut sorted = init_node_li.to_vec();
    sorted.sort_unstable();
    let count = u32::try_from(sorted.len()).map_err(|_| Error::BucketOverflow)?;
    let engine = MementoHash::new(count)?;
    let mut slot_to_node = Vec::with_capacity(sorted.len());
    let mut node_to_slot = HashMap::with_capacity(sorted.len());
    for (idx, node) in sorted.into_iter().enumerate() {
      let slot = u32::try_from(idx).map_err(|_| Error::BucketOverflow)?;
      if node_to_slot.insert(node, slot).is_some() {
        return Err(Error::DuplicateNode(node));
      }
      slot_to_node.push(node);
    }
    Ok(Self {
      engine,
      slot_to_node,
      node_to_slot,
    })
  }

  /// Adds `node` to the ring, reusing the most recently freed slot when available.
  pub fn add_node(&mut self, node: NodeId) -> Result<u32> {
    if self.node_to_slot.contains_key(&node) {
      return Err(Error::DuplicateNode(node));
    }
    let slot = self.engine.add_bucket()?;
    let idx = slot as usize;
    if idx >= self.slot_to_node.len() {
      self.slot_to_node.resize(idx + 1, NodeId::default());
    }
    self.slot_to_node[idx] = node;
    self.node_to_slot.insert(node, slot);
    Ok(slot)
  }

  /// Removes `node` from the ring while keeping at least one active node.
  pub fn remove_node(&mut self, node: NodeId) -> Result<u32> {
    let slot = self
      .node_to_slot
      .get(&node)
      .copied()
      .ok_or(Error::NodeNotFound(node))?;
    self.engine.remove_bucket(slot)?;
    self.node_to_slot.remove(&node);
    if let Some(cell) = self.slot_to_node.get_mut(slot as usize) {
      *cell = NodeId::default();
    }
    let cap = self.engine.capacity_len() as usize;
    if self.slot_to_node.len() > cap {
      self.slot_to_node.truncate(cap);
    }
    Ok(slot)
  }

  #[inline]
  fn node_at(&self, slot: u32) -> NodeId {
    debug_assert!((slot as usize) < self.slot_to_node.len());
    // SAFETY: `engine` always resolves to an active bucket strictly below
    // `capacity_len()`, and `slot_to_node.len()` matches `capacity_len()`.
    unsafe { *self.slot_to_node.get_unchecked(slot as usize) }
  }

  /// Routes an arbitrary byte key to its owning node.
  #[inline]
  pub fn route_key(&self, key: &[u8]) -> NodeId {
    self.node_at(self.engine.bucket(key))
  }

  /// Routes a virtual shard identifier to its default owning node.
  #[inline]
  pub fn route_shard(&self, shard: ShardId) -> NodeId {
    self.node_at(self.engine.bucket_u64(shard.0))
  }

  /// Returns the number of active nodes in the ring.
  #[inline]
  pub fn node_count(&self) -> usize {
    self.node_to_slot.len()
  }

  /// Returns whether `node` is currently present in the ring.
  #[inline]
  pub fn contains(&self, node: NodeId) -> bool {
    self.node_to_slot.contains_key(&node)
  }

  /// Returns all active nodes in ascending `NodeId` order.
  pub fn active_node_li(&self) -> Vec<NodeId> {
    let mut node_li: Vec<NodeId> = self.node_to_slot.keys().copied().collect();
    node_li.sort_unstable();
    node_li
  }

  /// Returns the assigned slot index for `node`, if active in the ring.
  #[inline]
  pub fn slot_of(&self, node: NodeId) -> Option<u32> {
    self.node_to_slot.get(&node).copied()
  }

  /// Returns the explicit slot table with `None` in removed positions.
  pub fn slot_table(&self) -> Vec<Option<NodeId>> {
    let cap = self.engine.capacity_len() as usize;
    let mut slot_li = Vec::with_capacity(cap);
    for idx in 0..cap {
      if self.engine.is_active(idx as u32) {
        slot_li.push(Some(self.slot_to_node[idx]));
      } else {
        slot_li.push(None);
      }
    }
    slot_li
  }

  /// Exports active slot assignments and replacement chain without redundant option tags.
  pub fn snapshot(&self) -> NodeRingSnapshot {
    let cap = self.engine.capacity_len() as usize;
    let active_len = self.engine.active_len() as usize;
    let mut slot_li = Vec::with_capacity(active_len);
    for idx in 0..cap {
      if self.engine.is_active(idx as u32) {
        slot_li.push(self.slot_to_node[idx]);
      }
    }
    NodeRingSnapshot {
      engine: self.engine.snapshot(),
      slot_li,
    }
  }

  /// Validates and restores a [`NodeRing`] preserving exact slot ownership and LIFO chain.
  pub fn from_snapshot(snap: &NodeRingSnapshot) -> Result<Self> {
    let engine = MementoHash::from_snapshot(&snap.engine)?;
    let cap = engine.capacity_len() as usize;
    let active_len = engine.active_len() as usize;
    if snap.slot_li.len() != active_len {
      let bad_slot = match u32::try_from(snap.slot_li.len()) {
        Ok(n) => n,
        Err(_) => engine.capacity_len(),
      };
      return Err(Error::InvalidSnapshotSlot(bad_slot));
    }
    let mut slot_to_node = Vec::with_capacity(cap);
    let mut node_to_slot = HashMap::with_capacity(active_len);
    let mut active_iter = snap.slot_li.iter().copied();
    for idx in 0..cap {
      let slot = idx as u32;
      if engine.is_active(slot) {
        let Some(node) = active_iter.next() else {
          return Err(Error::InvalidSnapshotSlot(slot));
        };
        if node_to_slot.insert(node, slot).is_some() {
          return Err(Error::DuplicateNode(node));
        }
        slot_to_node.push(node);
      } else {
        slot_to_node.push(NodeId::default());
      }
    }
    Ok(Self {
      engine,
      slot_to_node,
      node_to_slot,
    })
  }
}
