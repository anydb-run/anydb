//! Immutable erasure-coded storage pools with persistent version catalog and hot expansion.

mod catalog;
mod cluster;
mod error;
mod health;
mod hedged;
mod io;
mod ops;
mod types;

pub use cluster::PoolCluster;
pub use error::{PoolErr, PoolResult};
pub use health::{DriveHealth, HealthCfg};
pub use io::PutEcOpts;
pub use types::{
  ClusterCfg, DEFAULT_MAX_EC_WIDTH, DEFAULT_POOL_TIER, DriveSpec, ErasureSetCfg, ExpandTicket,
  HARD_MAX_EC_WIDTH, ObjLocator, PoolCfg, PoolState, single_drive_profile,
};
