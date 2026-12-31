//! Document identifier sets grouped by compressed posting-list shard.

pub use posting_shard::ShardedDocSet;

use crate::key::CHUNK_BITS;

/// Set of document identifiers grouped by compressed posting-list shard.
pub type DocSet = ShardedDocSet<{ CHUNK_BITS as u32 }>;
