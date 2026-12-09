//! Protocol-neutral cluster runtime shared by every engine front end.
//!
//! The module owns the pieces that do not depend on a wire protocol: the five
//! API v2 keyspace views, the catalog, the tenant and usage stores, the
//! cross-core invalidation feed, PD safe points and catalog GC. Protocol crates
//! layer their sessions and SQL stacks on top of these handles.

pub(crate) mod cdc;
mod cluster;
pub(crate) mod gc;
mod keyspace;
mod safepoint;

pub use cdc::RuntimeCdcFeed;
pub use cluster::CoreClusterRuntime;
#[cfg(feature = "pg")]
pub(crate) use cluster::unique_node_id;
pub use keyspace::CoreKeyspaceSet;
#[cfg(feature = "pg")]
pub(crate) use keyspace::compression_cfg;
pub use safepoint::SafePointRegistration;
#[cfg(feature = "pg")]
pub(crate) use safepoint::{delete_gc_barrier, set_gc_barrier};
