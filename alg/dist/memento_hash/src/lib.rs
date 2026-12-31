//! Minimal-disruption MementoHash consistent hashing and cluster node ring.

mod error;
mod memento;
mod ring;
mod types;

pub use error::{Error, Result};
pub use memento::{MementoEntry, MementoHash, MementoSnapshot, bucket_in, jump_hash};
pub use ring::{NodeRing, NodeRingSnapshot};
pub use types::{NodeId, ShardId};
