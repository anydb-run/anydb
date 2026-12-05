#![cfg_attr(docsrs, feature(doc_cfg))]

//! Multi-tenant `<prefix>_sys` control plane and per-core authentication.
//!
//! The crate owns five reserved system tables above the catalog range: tenant
//! metadata (`SYS_TENANT`), per-engine allocations (`SYS_TENANT_ALLOC`),
//! tenant roles with multi-protocol verifiers (`SYS_TENANT_ROLE`), ACL records
//! (`SYS_TENANT_ACL`) and platform role bindings (`SYS_TENANT_BINDING`).
//! [`TenantSnapshot::encode_row_li`] produces the exact `(key, value)` rows,
//! including the globally unique tenant and role name index rows.
//!
//! The infra core loads each [`TenantSnapshot`] once and installs it into a
//! per-worker [`TenantPlane`]. A login then resolves from one unified snapshot
//! cache probe and a connection lease increments local counters, so neither
//! path performs a cross-keyspace read. Committed metadata changes arrive as a
//! [`TenantInvalidation`] message carrying the writing commit timestamp, so a
//! slow reload can never overwrite a newer invalidation.

mod auth;
mod cache;
mod codec;
mod error;
mod key;
mod model;
mod store;

pub use auth::{AuthLookup, NoopLoader, TenantLoader, TenantPlane};
pub use cache::{TenantCache, TenantEntry, TenantInvalidation};
pub use error::{Error, Result};
pub use key::{
  SYS_CONN_LEASE, SYS_TENANT, SYS_TENANT_ACL, SYS_TENANT_ALLOC, SYS_TENANT_BINDING,
  SYS_TENANT_ROLE, TENANT_TABLE_END, TenantStream, acl_key, acl_prefix, conn_lease_key,
  conn_lease_prefix, engine_alloc_key, engine_alloc_prefix, is_tenant_key, platform_binding_key,
  platform_binding_prefix, tenant_id_of, tenant_key, tenant_name_key, tenant_prefix,
  tenant_role_key, tenant_role_name_key, tenant_role_prefix, tenant_stream_range,
};
pub use model::{
  AclRecord, ConnLeaseSlice, EnabledEngineSet, EngineAllocation, PlatformRoleBinding, TenantMeta,
  TenantRole, TenantSnapshot,
};
pub use store::TenantRow;
