//! Multi-replica quorum object channel for high-frequency WAL and Manifest files.

#![forbid(unsafe_code)]

mod ops;
mod quorum;
mod record;
mod replica;
mod slot;
mod stream_page;

pub use record::WriteVer;
pub use replica::{ReplicaNode, WalRepStore};
