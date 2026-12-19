//! User validation and role effective-scope helpers.

use super::*;

/// Largest user display name accepted by the directory.
const USER_NAME_MAX_BYTE: usize = 128;

pub(super) fn role_holds_admin(role: &OrgRole, meta: &OrgMeta, now_us: u64) -> bool {
  // `conn_limit = 0` denies new logins but does not remove the role's admin
  // capability; PostgreSQL allows setting the last administrator to zero
  // without deleting the role or downgrading its scope.
  !meta.suspended
    && meta.enabled_engine_set.contains(role.engine)
    && role.can_login
    && role.valid_until_us.is_none_or(|until| until > now_us)
}

pub(super) fn effective_scope(role: &OrgRole, binding_li: &[PlatformRoleBinding]) -> RoleScope {
  binding_li
    .iter()
    .find(|binding| {
      binding.enabled && binding.engine == role.engine && binding.role_id == role.role_id
    })
    .map_or(role.scope, |binding| binding.scope.min(role.scope))
}

pub(super) fn validate_user_name(name: &str) -> Result<()> {
  if name.is_empty()
    || name.len() > USER_NAME_MAX_BYTE
    || name.trim() != name
    || name.contains('@')
    || name.chars().any(char::is_control)
  {
    return Err(Error::InvalidUser {
      reason: "invalid user name",
    });
  }
  Ok(())
}

