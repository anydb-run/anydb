//! Role limit validation against the owning organization policy.

use super::*;

/// Rejects mutations of role fields owned by the database provisioning
/// lifecycle.
///
/// A dedicated database login is bound to one provisioning install record, so
/// its `allowed_db_id` and database-scoped role scope must stay intact for
/// retirement and resource listing to recognize it. Ordinary roles may still
/// receive a database boundary when a scoped role is granted to them, and
/// their `user_id` binding is immutable once set.
pub(super) fn validate_role_update(old: &OrgRole, new: &OrgRole) -> Result<()> {
  if old.user_id != new.user_id {
    return Err(Error::RoleNotAuthorized);
  }
  if old.allowed_db_id.is_some() && new.allowed_db_id != old.allowed_db_id {
    return Err(Error::InvalidRole {
      reason: "dedicated role database binding is immutable",
    });
  }
  if old.allowed_db_id.is_some() && new.scope != old.scope {
    return Err(Error::InvalidRole {
      reason: "dedicated role scope is immutable",
    });
  }
  Ok(())
}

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
