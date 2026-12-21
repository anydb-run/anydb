//! Core cluster node and shard identifiers.

use core::fmt::{Display, Formatter, Result as FmtResult};

use serde::{Deserialize, Serialize};

/// Unique identifier of one cluster node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize)]
pub struct NodeId(pub u64);

impl Display for NodeId {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    write!(f, "node-{}", self.0)
  }
}

/// Unique identifier of one virtual shard bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize)]
pub struct ShardId(pub u64);

impl Display for ShardId {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    write!(f, "shard-{}", self.0)
  }
}
