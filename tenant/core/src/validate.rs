//! Shared validation guards for control-plane mutations over R03 static tables.

use anydb_rel_sys::{
  GrantRow, PrincipalMemberRow, PrincipalRow, ResourceRow, TRIGGER_HARD_MAX_DEPTH,
  TriggerRuleRecord,
};
use anydb_spi_tenant::HARD_MAX_DEPTH;

use crate::error::{Error, Result};

const _: () = assert!(HARD_MAX_DEPTH == TRIGGER_HARD_MAX_DEPTH);

/// Validates a `principal` row before a control-plane insert or update.
pub fn validate_principal_row(row: &PrincipalRow, is_root_admin: bool) -> Result<()> {
  anydb_rel_sys::validate_principal_row(row, is_root_admin).map_err(Error::from)
}

/// Validates a `principal_member` edge before a control-plane insert or update.
pub fn validate_principal_member_row(row: &PrincipalMemberRow) -> Result<()> {
  anydb_rel_sys::validate_principal_member_row(row).map_err(Error::from)
}

/// Validates a `grant` row before a control-plane insert or update.
pub fn validate_grant_row(row: &GrantRow, is_root_admin: bool) -> Result<()> {
  anydb_rel_sys::validate_grant_row(row, is_root_admin).map_err(Error::from)
}

/// Validates a `resource` row before a control-plane insert or update.
pub fn validate_resource_row(row: &ResourceRow) -> Result<()> {
  anydb_rel_sys::validate_resource_row(row).map_err(Error::from)
}

/// Validates a `trigger_rule` row before a control-plane insert or update.
pub fn validate_trigger_rule_row(row: &TriggerRuleRecord) -> Result<()> {
  anydb_rel_sys::validate_trigger_rule_row(row).map_err(Error::from)
}
