//! MementoHash modern consistent hashing and cluster node ring.

mod error;
mod memento;
mod ring;
mod types;

pub use error::{HashErr, HashResult};
pub use memento::{MementoHash, bucket_in, hash64, jump_hash};
pub use ring::NodeRing;
pub use types::{NodeId, ShardId};
