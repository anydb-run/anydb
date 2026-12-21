//! Multi-replica quorum object channel for high-frequency WAL and Manifest files.

mod replica;

pub use replica::{ReplicaNode, WalRepStore};
