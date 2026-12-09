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

pub use cdc::{
  CdcFeedSpi, FeedKind, GrpcFeed, RuntimeCdcFeed, coalesce_batch_invalidation_li, sys_meta_cfg,
};
pub use cluster::{
  CdcFactory, ClusterRuntimeOf, CoreClusterRuntime, CoreTenantPlane, KeyspaceSetOf, unique_node_id,
};
pub use gc::{advance_gc_with_backend, advance_gc_with_pd};
pub use keyspace::{CoreKeyspaceSet, compression_cfg};
pub use safepoint::{
  RuntimeGc, SafePointRegistration, delete_gc_barrier, delete_gc_barrier_with, set_gc_barrier,
  set_gc_barrier_with,
};
