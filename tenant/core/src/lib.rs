//! Multi-tenant control plane for anydb: recursive tenant tree, O(1) gate cache,
//! cross-engine resource directory, authorization, streaming system tables and
//! transactional trigger outbox.

mod auth;
mod error;
mod event;
mod gate;
mod key;
mod model;
mod plane;
mod resource;
mod view;

pub use error::{Error, Result};
pub use event::{RuleArgs, encode_outbox_row};
pub use gate::GateSlot;
pub use key::{
  ALLOC_TABLE, OUTBOX_TABLE, alloc_key, child_entry_pk, child_entry_prefix, decode_child_entry_pk,
  decode_retire_pk, decode_tenant_pk, grant_pk, index_key, outbox_key, outbox_pk,
  principal_name_value,
  principal_pk, resource_global_key, resource_global_prefix, resource_name_value, resource_pk,
  retire_task_pk, retire_task_prefix, route_slug_key, row_key, tenant_child_index_value,
  tenant_name_index_value, tenant_pk, trigger_error_pk, trigger_rule_pk, usage_pk,
};
pub use model::{
  ACCESS_KEY_LEN, AccessKeyId, CAP_TENANT_ADMIN, CredentialRecord, ERR_LOOP_DEPTH_EXCEEDED,
  GrantRecord, OutboxEntry, PrincipalRecord, RESOURCE_ACTIVE, RESOURCE_RETIRED, RESOURCE_RETIRING,
  RULE_SCOPE_SELF, RULE_SCOPE_SUBTREE, ResourceRecord, RetireTask, TenantMeta, TriggerErrorRecord,
  TriggerRuleRecord, UsageRecord, envelope_for_rule, is_valid_route_slug, parse_tenant_route,
};
pub use plane::TenantPlane;
pub use resource::ResourceArgs;
pub use view::TenantCursor;
