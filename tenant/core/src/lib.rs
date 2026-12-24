//! Multi-tenant control plane for anydb: recursive tenant tree, `O(1)` CDC-driven
//! gate cache with fail-closed stale guard, cross-engine resource directory,
//! atomic 5-item bootstrap, and transactional trigger outbox over `anydb_rel_sys`.

#![forbid(unsafe_code)]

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
mod validate;

pub use auth::EngineAuthLookup;
pub use cache::DEFAULT_CACHE_CAP;
pub use error::{Error, Result};
pub use event::{RuleArgs, encode_outbox_row};
pub use gate::GateSlot;
pub use key::outbox_key;
pub use model::{
  ACCESS_KEY_LEN, AccessKeyId, CAP_TENANT_ADMIN, CredentialRecord, ERR_LOOP_DEPTH_EXCEEDED,
  GrantRecord, PrincipalRecord, RESOURCE_ACTIVE, RESOURCE_PROVISIONING, RESOURCE_RETIRED,
  RESOURCE_RETIRING, RULE_SCOPE_SELF, RULE_SCOPE_SUBTREE, ResourceRecord, RetireTask, TenantMeta,
  envelope_for_rule, is_valid_route_slug, parse_tenant_route,
};
pub use plane::TenantPlane;
pub use resource::{RESOURCE_RECOVERY_PAGE_LIMIT, ResourceArgs};
pub use validate::{
  validate_grant_row, validate_principal_member_row, validate_principal_row,
  validate_resource_row, validate_trigger_rule_row,
};
