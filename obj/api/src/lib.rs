//! Core object storage contracts for anydb.
//!
//! Every trait uses `!Send` RPITIT futures matching the single-threaded `hio`
//! reactor model. Reads expose exact byte-range slices so upper layers never
//! amplify small SST blocks into whole 4 MiB chunk fetches. Writes carry
//! explicit conditional modes including `EpochFence` to prevent split-brain
//! writes during sub-second shard failover.

mod error;
mod mem;
mod store;
mod types;

pub use error::{ObjErr, ObjResult};
pub use mem::MemObjStore;
pub use store::ObjStore;
pub use types::{Epoch, ObjKey, ObjMeta, PoolId, PutMode, RangeSpec, SetId};
