//! Multi-tenant control plane for anydb: recursive tenant tree, `O(1)` CDC-driven
//! gate cache with fail-closed stale guard, cross-engine resource directory,
//! atomic root bootstrap, and transactional trigger outbox over `anydb_rel_sys`.

#![forbid(unsafe_code)]

/// Global name mapping a source and binding to a tenant.
pub const GLOBAL_NAME_SOURCE_BINDING: u8 = 10;
/// Global name ordered by tenant id for bound tenant directory scans.
pub const GLOBAL_NAME_TENANT_DIR: u8 = 12;
/// Global resource directory mapping a resource id to its tenant.
pub const GLOBAL_NAME_RESOURCE_ORG: u8 = 13;

mod auth;
mod cache;
mod error;
mod event;
mod gate;
mod key;
mod lease;
mod model;
mod plane;
mod resource;
mod token;
mod validate;
mod valkey;

pub use auth::EngineAuthLookup;
pub use cache::DEFAULT_CACHE_CAP;
pub use error::{Error, Result};
pub use event::{CertEventKind, CertEventPayload, RuleArgs, encode_outbox_row};
pub use gate::GateSlot;
pub use key::{AllocCategory, outbox_key};
pub use model::{
  ACCESS_KEY_LEN, AccessKeyId, CAP_CLUSTER_ADMIN, CAP_TENANT_ADMIN, CredentialRecord,
  ERR_LOOP_DEPTH_EXCEEDED, GrantRecord, PrincipalRecord, RESOURCE_ACTIVE, RESOURCE_PROVISIONING,
  RESOURCE_RETIRED, RESOURCE_RETIRING, RULE_SCOPE_SELF, RULE_SCOPE_SUBTREE, ResourceRecord,
  ResourceState, RetireTask, SourceBinding, TenantMeta, envelope_for_rule, is_grant_active,
  is_valid_route_slug, parse_tenant_route,
};
pub use plane::{
  BootstrapCredential, BootstrapRootOutcome, ROOT_CREDENTIAL_ENGINES, TenantPlane,
  format_s3_access_key, format_s3_access_key_u64,
};
pub use resource::{RESOURCE_RECOVERY_PAGE_LIMIT, ResourceArgs};
pub use token::{
  API_TOKEN_PREFIX, API_TOKEN_VERIFIER_VERSION, ApiTokenVerifierV1, CRED_KIND_API_TOKEN,
};
pub use validate::{
  validate_grant_row, validate_principal_member_row, validate_principal_row, validate_resource_row,
  validate_trigger_rule_row,
};
