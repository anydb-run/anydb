//! Immutable erasure-coded storage pools with three-step online hot expansion.

mod cluster;
mod error;
mod types;

pub use cluster::PoolCluster;
pub use error::{PoolErr, PoolResult};
pub use types::{DriveSpec, ErasureSetCfg, ExpandTicket, ObjLocator, PoolCfg};
