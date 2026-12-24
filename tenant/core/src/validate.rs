//! Shared validation guards for `ControlledDirect` PG DML mutations over
//! R03 control-plane static tables.

use anydb_rel_sys::{
  GrantRow, PrincipalMemberRow, PrincipalRow, ResourceRow, TriggerRuleRecord,
};
use anydb_spi_tenant::HARD_MAX_DEPTH;

use crate::error::{Error, Result};

/// Validates a `principal` row before a `ControlledDirect` PG DML insert or update.
pub fn validate_principal_row(row: &PrincipalRow) -> Result<()> {
  if row.tenant_id == 0 || row.principal_id == 0 {
    return Err(Error::InvalidRow("zero tenant or principal id"));
  }
  if row.name.trim().is_empty() {
    return Err(Error::InvalidRow("principal name cannot be empty"));
  }
  if row.kind > 3 {
    return Err(Error::InvalidRow("invalid principal kind"));
  }
  Ok(())
}

/// Validates a `principal_member` edge before a `ControlledDirect` PG DML insert or update.
pub fn validate_principal_member_row(row: &PrincipalMemberRow) -> Result<()> {
  if row.tenant_id == 0 || row.role_id == 0 || row.member_id == 0 {
    return Err(Error::InvalidRow("zero id in principal_member"));
  }
  if row.role_id == row.member_id {
    return Err(Error::Conflict);
  }
  Ok(())
}

/// Validates a `grant` row before a `ControlledDirect` PG DML insert or update.
pub fn validate_grant_row(row: &GrantRow) -> Result<()> {
  if row.tenant_id == 0 || row.resource_id == 0 || row.principal_id == 0 {
    return Err(Error::InvalidRow("zero id in grant"));
  }
  Ok(())
}

/// Validates a `resource` row before a `ControlledDirect` PG DML insert or update.
pub fn validate_resource_row(row: &ResourceRow) -> Result<()> {
  if row.tenant_id == 0 || row.resource_id == 0 {
    return Err(Error::InvalidRow("zero tenant or resource id"));
  }
  if row.namespace.trim().is_empty() || row.name.trim().is_empty() {
    return Err(Error::InvalidRow("resource namespace/name cannot be empty"));
  }
  if row.state > 2 {
    return Err(Error::InvalidRow("invalid resource state"));
  }
  Ok(())
}

/// Validates a `trigger_rule` row before a `ControlledDirect` PG DML insert or update.
pub fn validate_trigger_rule_row(row: &TriggerRuleRecord) -> Result<()> {
  if row.tenant_id == 0 || row.rule_id == 0 {
    return Err(Error::InvalidRow("zero tenant or rule id"));
  }
  if anydb_spi_type::normalize_fn_module_path(&row.target_path).is_err() {
    return Err(Error::InvalidRow("invalid trigger target_path"));
  }
  if row.max_depth > HARD_MAX_DEPTH {
    return Err(Error::InvalidRow("trigger max_depth exceeds hard limit"));
  }
  if row.timeout_ms == 0 {
    return Err(Error::InvalidRow("trigger timeout_ms cannot be zero"));
  }
  if row.max_attempts == 0 {
    return Err(Error::InvalidRow("trigger max_attempts cannot be zero"));
  }
  Ok(())
}
