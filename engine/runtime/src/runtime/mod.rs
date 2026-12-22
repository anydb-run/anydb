//! Protocol-neutral cluster runtime shared by every engine front end.
//!
//! The module owns the pieces that do not depend on a wire protocol: the five
//! API v2 keyspace views, the catalog, the org and usage stores, the
//! cross-core invalidation feed, GC safe points and barriers, and catalog GC.
//! Protocol crates layer their sessions and SQL stacks on top of these handles.

pub(crate) mod cdc;
mod cluster;
pub(crate) mod gc;
mod keyspace;
mod resource_group;
mod safepoint;

pub use cdc::{
  BackgroundCdcFeed, CdcFeedSpi, CdcOpen, RuntimeCdcFeed, coalesce_batch_invalidation_li,
  reopen_feed, sys_meta_cfg,
};
pub use cluster::{CoreClusterRuntime, CoreOrgPlane, pid_node_field, unique_node_id};
pub use gc::{advance_gc, advance_gc_routed};
pub use keyspace::{CoreKeyspaceSet, slot_li};
pub use resource_group::validate_resource_groups;
pub use safepoint::{SafePointRegistration, delete_gc_barrier, set_gc_barrier};
