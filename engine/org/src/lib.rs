#![cfg_attr(docsrs, feature(doc_cfg))]

//! Multi-org `<prefix>_sys` control plane and per-core authentication.
//!
//! The crate owns six reserved system tables inside the `[1, 64)` metadata
//! window: org metadata (`SYS_ORG`), per-engine allocations
//! (`SYS_ORG_ALLOC`), org roles with multi-protocol verifiers
//! (`SYS_ORG_ROLE`), ACL records (`SYS_ORG_ACL`), platform role bindings
//! (`SYS_ORG_BINDING`) and generic engine ACL documents
//! (`SYS_ORG_ACL_DOC`). The last table carries multi-password verifiers,
//! selectors, RBAC roles and rule payloads keyed by `(org, engine, kind,
//! name)`, so a dynamic ACL change converges through CDC without an inter-node
//! RPC. [`OrgSnapshot::encode_row_li`] produces
//! the exact `(key, value)` rows, including the globally unique org and role
//! name index rows. Durable connection quotas live above the CDC metadata window
//! in `SYS_CONN_LEASE`, so a hot lease rewrite never invalidates a cached
//! snapshot.
//!
//! The infra core loads each [`OrgSnapshot`] once and installs it into a
//! per-worker [`OrgPlane`]. A login resolves from one unified snapshot cache
//! probe and a connection lease increments local counters, so neither path
//! performs a cross-keyspace read. Committed metadata changes arrive as a
//! [`OrgInvalidation`] message carrying the writing commit timestamp, so a
//! slow reload can never overwrite a newer invalidation.
//!
//! Every worker core must build its plane from its own `(NodeId, LeaseOwnerId)`
//! pair. [`worker_node_id`] derives the node half from the cluster node id and
//! the core index; sharing one identity across cores makes their `SYS_CONN_LEASE`
//! slices overwrite and expire each other.

mod auth;
mod bootstrap;
mod cache;
mod codec;
mod error;
mod key;
mod lookup;
mod model;
mod quota;
mod role_index;
mod store;
mod tikv;

use anydb_base::NodeId;
pub use auth::{LEASE_RENEW_MARGIN_MS, LEASE_TTL_MS, OrgPlane};
pub use bootstrap::{
  DEFAULT_ORG, DEFAULT_ROLE_OID, EngineBootstrapReq, bootstrap_default_engine, seed_org_id,
};
pub use cache::{
  CacheObserved, DEFAULT_NEG_CACHE_TTL_MS, OrgCache, OrgEntry, OrgInvalidation,
  OrgInvalidationTarget,
};
pub use error::{Error, Result};
pub use key::{
  ConnLeaseRow, ConnLeaseScope, ORG_TABLE_END, OrgStream, SYS_CONN_LEASE, SYS_ORG, SYS_ORG_ACL,
  SYS_ORG_ACL_DOC, SYS_ORG_ALLOC, SYS_ORG_BINDING, SYS_ORG_ROLE, acl_doc_key, acl_doc_org_prefix,
  acl_doc_prefix, acl_key, acl_prefix, conn_lease_fence_key, conn_lease_key, conn_lease_org_prefix,
  conn_lease_scope_prefix, engine_alloc_key, engine_alloc_prefix, is_org_key, org_id_of, org_key,
  org_name_key, org_prefix, org_role_key, org_role_main_prefix, org_role_member_key,
  org_role_member_org_prefix, org_role_member_prefix, org_role_member_rev_key,
  org_role_member_rev_prefix, org_role_name_key, org_role_prefix, org_stream_range,
  parse_acl_doc_key, parse_conn_lease_key, platform_binding_key, platform_binding_prefix,
};
pub use lookup::{AuthLookup, DatabasePolicy, HostMatcher, OrgLoader, host_match};
pub use model::{
  AclDoc, AclDocKind, AclRecord, ConnLeaseSlice, EnabledEngineSet, EngineAllocation, OrgMeta,
  OrgMetaRow, OrgRole, OrgSnapshot, PlatformRoleBinding, RoleMember,
};
pub use role_index::RoleMemberIndex;
pub use store::OrgRow;
pub use tikv::{ConnLeaseStore, LeaseReq, MAX_CAS_ROUND, REQUEST_SOURCE, TiKvOrgStore};

/// Offset applied to one packed `(cluster, core)` pair so it is never zero.
const WORKER_NODE_OFFSET: u64 = 1;

/// Maps one cluster node id and worker core index onto a unique `NodeId`.
///
/// The pair is packed into one 64-bit value and offset by one, so `(0, 0)`
/// still yields a non-zero identifier. Every ordered pair except the all-ones
/// `(u32::MAX, u32::MAX)` maps to a distinct `NodeId`; that single pair
/// overflows the packed range and returns `None` instead of wrapping onto
/// another core. Every worker core of one process must pass its own `core_id`;
/// sharing a `NodeId` across cores makes their `SYS_CONN_LEASE` slices
/// overwrite and expire each other.
#[inline]
pub const fn worker_node_id(cluster_node_id: u32, core_id: u32) -> Option<NodeId> {
  let packed = ((cluster_node_id as u64) << 32) | (core_id as u64);
  match packed.checked_add(WORKER_NODE_OFFSET) {
    Some(raw) => NodeId::new(raw),
    None => None,
  }
}

/// Recovers the compute-node id from a [`worker_node_id`] pack.
///
/// `SYS_NODE_LEASE` is keyed by the raw compute-node id, while a quota slice is
/// keyed by the per-worker pack. The quota store must therefore translate the
/// slice owner back before probing the node lease, or every liveness check
/// misses and a crashed node keeps its reservation forever.
#[inline]
pub const fn cluster_node_id_of(worker_id: NodeId) -> u32 {
  (worker_id.get().saturating_sub(WORKER_NODE_OFFSET) >> 32) as u32
}
