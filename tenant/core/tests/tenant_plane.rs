//! Integration tests for the tenant control plane.

#[path = "tenant_plane/common.rs"]
mod common;
#[path = "tenant_plane/core_and_auth.rs"]
mod core_and_auth;
#[path = "tenant_plane/fault_and_ancestor.rs"]
mod fault_and_ancestor;
#[path = "tenant_plane/pattern_contract.rs"]
mod pattern_contract;
#[path = "tenant_plane/rules_and_cdc.rs"]
mod rules_and_cdc;
