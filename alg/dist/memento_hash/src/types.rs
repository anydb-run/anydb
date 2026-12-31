//! Core node and shard identifiers with `icode` binary encoding.

use core::fmt::{Display, Formatter, Result as FmtResult};

use icode::{Decode, Encode};

/// Unique identifier of one cluster node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Encode, Decode)]
pub struct NodeId(pub u64);

impl Display for NodeId {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    write!(f, "node-{}", self.0)
  }
}

/// Unique identifier of one virtual shard bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Encode, Decode)]
pub struct ShardId(pub u64);

impl Display for ShardId {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    write!(f, "shard-{}", self.0)
  }
}
