//! Minimal protocol-agnostic contracts shared by all anydb tenant engines.
//!
//! Identifiers (`TenantId`, `PrincipalId`, `ResourceId`, `CredentialId`,
//! `EngineId`, `EngineMask`) are sourced directly from `anydb_spi_type` with
//! zero cross-crate re-exports.

#![forbid(unsafe_code)]

mod control;
mod engine;
mod error;
mod event;
mod gate;
mod meta;
mod plane;
mod schema_id;
mod session;
mod valkey;
pub use control::{
  ConnLeaseReq, EngineAuthSpi, EngineLoginReq, LeasePlaneHost, LeaseRenewSpi, ResolvedLogin,
  SessionIdentity, TenantDestroySpi,
};
pub use engine::{
  EngineAdapterSpi, EngineChain, EngineEnd, EngineHub, EngineLink, ProvisionReq, ProvisionRes,
  RetireReq,
};
pub use error::{TenantErr, TenantResult};
pub use event::{
  CAP_CLUSTER_ADMIN, CAP_TENANT_ADMIN, CapMask, DEFAULT_MAX_DEPTH, EventEnvelope, EventInput,
  EventInputRef, EventScope, HARD_MAX_DEPTH, MAX_INLINE_PAYLOAD_BYTE, TriggerCtx,
  match_event_pattern,
};
pub use gate::{AncestorPath, MAX_TENANT_DEPTH, TenantGate};
pub use meta::{
  AllocCategory, PendingRetireResource, TenantMeta, is_valid_route_slug, parse_tenant_route,
};
pub use plane::{
  ApiTokenInfo, ApiTokenIssueReq, ApiTokenIssued, ApiTokenListReq, ApiTokenPrincipal,
  ApiTokenRevokeReq, ApiTokenVerifyReq, AuthorizeSyncReq, CreateChildReq, TenantPlaneSpi,
};
pub use schema_id::sys_table_id;
pub use session::{AuthSession, ConnLease, CredentialMode, CredentialPayload};
pub use valkey::{
  VALKEY_ALL, VALKEY_READ, VALKEY_SCRIPT, VALKEY_WRITE, ValkeyAdapter, ValkeyBinding, ValkeyOp,
};
