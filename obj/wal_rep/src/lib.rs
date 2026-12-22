//! Multi-replica quorum object channel for high-frequency WAL and Manifest files.

mod ops;
mod quorum;
mod record;
mod replica;
mod stream_page;

pub use record::WriteVer;
pub use replica::{ReplicaNode, WalRepStore};
