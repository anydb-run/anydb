//! Protocol-neutral cluster runtime shared by every engine front end.
//!
//! The module owns the pieces that do not depend on a wire protocol: the five
//! API v2 keyspace views, the catalog, the org and usage stores, the
//! cross-core invalidation feed, PD safe points and catalog GC. Protocol crates
//! layer their sessions and SQL stacks on top of these handles.

pub(crate) mod cdc;
mod cluster;
pub(crate) mod gc;
mod keyspace;
mod resource_group;
mod safepoint;

pub use cdc::{
  CdcFeedSpi, CdcOpen, GrpcFeed, RuntimeCdcFeed, coalesce_batch_invalidation_li, reopen_feed,
  sys_meta_cfg,
};
pub use cluster::{
  ClusterRuntimeOf, CoreClusterRuntime, CoreOrgPlane, KeyspaceSetOf, unique_node_id,
};
pub use gc::advance_gc_with_pd;
pub use keyspace::{CoreKeyspaceSet, compression_cfg};
pub use resource_group::{verify_configured_resource_groups, verify_pd_resource_groups};
pub use safepoint::{SafePointRegistration, delete_gc_barrier, set_gc_barrier};
