//! Arbitrary-`NodeId` routing ring built on [`MementoHash`].

use ihash::{HashMap, HashMapExt};

use crate::error::{HashErr, HashResult};
use crate::memento::MementoHash;
use crate::types::{NodeId, ShardId};

/// Consistent hashing ring mapping keys and shards onto arbitrary [`NodeId`] values.
#[derive(Debug, Clone)]
pub struct NodeRing {
  engine: MementoHash,
  slot_to_node: Vec<Option<NodeId>>,
  node_to_slot: HashMap<NodeId, u32>,
}

impl NodeRing {
  /// Constructs a ring from a non-empty list of unique nodes.
  ///
  /// Input nodes are sorted before slot assignment so independent peers build
  /// identical rings from the same active membership set.
  pub fn new(init_node_li: &[NodeId]) -> HashResult<Self> {
    if init_node_li.is_empty() {
      return Err(HashErr::EmptyRing);
    }
    let mut sorted = init_node_li.to_vec();
    sorted.sort_unstable();
    let count = u32::try_from(sorted.len()).map_err(|_| HashErr::BucketOverflow)?;
    let engine = MementoHash::new(count)?;
    let mut slot_to_node = Vec::with_capacity(sorted.len());
    let mut node_to_slot = HashMap::with_capacity(sorted.len());
    for (idx, node) in sorted.into_iter().enumerate() {
      let slot = u32::try_from(idx).map_err(|_| HashErr::BucketOverflow)?;
      if node_to_slot.insert(node, slot).is_some() {
        return Err(HashErr::DuplicateNode(node));
      }
      slot_to_node.push(Some(node));
    }
    Ok(Self {
      engine,
      slot_to_node,
      node_to_slot,
    })
  }

  /// Adds `node` to the ring, reusing the most recently freed slot when available.
  pub fn add_node(&mut self, node: NodeId) -> HashResult<u32> {
    if self.node_to_slot.contains_key(&node) {
      return Err(HashErr::DuplicateNode(node));
    }
    let slot = self.engine.add_bucket()?;
    let idx = slot as usize;
    if idx >= self.slot_to_node.len() {
      self.slot_to_node.resize(idx + 1, None);
    }
    self.slot_to_node[idx] = Some(node);
    self.node_to_slot.insert(node, slot);
    Ok(slot)
  }

  /// Removes `node` from the ring while keeping at least one active node.
  pub fn remove_node(&mut self, node: NodeId) -> HashResult<u32> {
    let slot = self
      .node_to_slot
      .get(&node)
      .copied()
      .ok_or(HashErr::NodeNotFound(node))?;
    self.engine.remove_bucket(slot)?;
    self.node_to_slot.remove(&node);
    if let Some(cell) = self.slot_to_node.get_mut(slot as usize) {
      *cell = None;
    }
    let cap = self.engine.capacity_len() as usize;
    if self.slot_to_node.len() > cap {
      self.slot_to_node.truncate(cap);
    }
    Ok(slot)
  }

  #[inline]
  fn node_at(&self, slot: u32) -> NodeId {
    if let Some(Some(node)) = self.slot_to_node.get(slot as usize).copied() {
      return node;
    }
    self
      .slot_to_node
      .iter()
      .copied()
      .flatten()
      .next()
      .unwrap_or(NodeId(0))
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
}
