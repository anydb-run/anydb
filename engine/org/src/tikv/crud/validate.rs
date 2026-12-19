//! Role limit validation against the owning organization policy.

use super::*;

/// Rejects a role whose limits are wider than its org policy.
pub(super) fn validate_role_limit(role: &OrgRole, org: Option<&OrgMeta>) -> Result<()> {
  let ceiling = org.map_or(TimeoutCeiling::default(), |meta| meta.timeout_ceiling);
  role
    .timeout_ceiling
    .validate_child(ceiling)
    .map_err(|kind| Error::LimitExceedsOrg {
      kind,
      requested_ms: role.timeout_ceiling.limit(kind),
      org_max_ms: ceiling.limit(kind),
    })?;
  if role.conn_limit < -1 {
    return Err(Error::InvalidRole {
      reason: "role connection limit must be -1 or non-negative",
    });
  }
  let requested = if role.conn_limit == -1 {
    0
  } else {
    role.conn_limit.unsigned_abs()
  };
  let org_max = org.map_or(0, |meta| meta.max_conn);
  if org_max > 0 && requested > org_max {
    return Err(Error::ConnLimitExceedsOrg { requested, org_max });
  }
  Ok(())
}
