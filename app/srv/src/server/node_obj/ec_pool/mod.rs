//! Cluster-wide erasure-coded pool discovery, layout persistence, cold-start recovery, and bounded GC scheduling (`IF131` + `IF184` + `IF187` + `IF262`).

mod cluster_expand;
mod control;
mod gc;
mod layout;
mod open;
mod replace_replica;
mod replicas;
mod topo_resolver;

pub use cluster_expand::{
  ClusterDriveSpec, ClusterPoolSpec, ClusterSetSpec, PreparedClusterExpand, RemoteExpandCfg,
};
pub use control::{LocalDriveSpec, LocalPoolSpec, LocalSetSpec, PoolControlPlane};
pub use gc::{
  EcGcObs, EcGcSchedStats, GcClusterCoord, ObjGcLoopCfg, spawn_ec_gc_loop_with_cfg,
  spawn_ec_gc_loop_with_coord,
};
pub(super) use gc::{default_cluster_coord, spawn_ec_gc_loop};
pub(super) use layout::fresh_group;
pub use layout::{EcPoolLayout, decode_ec_pool_layout, sort_peer_addr_li};
use layout::{SlotStore, build_initial_ec_sets};
pub(super) use open::{EcPoolOpenSpec, cold_start_backoff, open_persisted_ec_pool};

use super::POOL_LAYOUT_KEY;
use crate::server::obj_adapter::{LocalDiskObj, NodeObjDrive, NodePoolMetaStore};
