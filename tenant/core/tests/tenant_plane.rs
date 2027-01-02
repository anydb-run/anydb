//! Integration tests for the tenant control plane.

#[path = "tenant_plane/api_tokens.rs"]
mod api_tokens;
#[path = "tenant_plane/common.rs"]
mod common;
#[path = "tenant_plane/core_and_auth.rs"]
mod core_and_auth;
#[path = "tenant_plane/fault_and_ancestor.rs"]
mod fault_and_ancestor;
#[path = "tenant_plane/gv10_hardening.rs"]
mod gv10_hardening;
#[path = "tenant_plane/pattern_contract.rs"]
mod pattern_contract;
#[path = "tenant_plane/rule_id_alloc.rs"]
mod rule_id_alloc;
#[path = "tenant_plane/rules_and_cdc.rs"]
mod rules_and_cdc;
#[path = "tenant_plane/transient_read_and_error.rs"]
mod transient_read_and_error;
#[path = "tenant_plane/valkey.rs"]
mod valkey;
#[path = "tenant_plane/valkey_replica_credential.rs"]
mod valkey_replica_credential;
