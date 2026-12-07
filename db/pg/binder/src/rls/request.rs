//! Statement compile request and prepared-plan cache key.

use anydb_base::{RoleId, ScopeId};

use super::{Cmd, RlsPolicy, SecurityMode};

#[derive(Debug, Clone)]
pub struct RlsRequest<'a> {
  /// Logical table being queried.
  pub table_id: u64,
  /// Session role.
  pub role_id: RoleId,
  /// `rolbypassrls`.
  pub bypass_rls: bool,
  /// Whether the session role owns the table.
  pub is_owner: bool,
  /// `ALTER TABLE ... FORCE ROW LEVEL SECURITY`.
  pub force_rls: bool,
  /// Whether RLS is enabled on the table.
  pub rls_enabled: bool,
  /// Mode A scope that always applies.
  pub mode_a_scope: Option<ScopeId>,
  /// Statement shape.
  pub cmd: Cmd,
  /// View security context.
  pub security: SecurityMode,
  /// Catalog version of the policy set.
  pub policy_version: u64,
  /// Version of the effective role's membership set.
  pub role_member_version: u64,
  /// Roles inherited by the invoker.
  pub invoker_role_member_li: &'a [RoleId],
  /// Roles inherited by a definer view owner.
  pub owner_role_member_li: &'a [RoleId],
  /// Whether the command reads table columns and therefore needs `SELECT`
  /// policies.
  pub reads_column: bool,
  /// Policies of the table.
  pub policy_li: &'a [RlsPolicy],
}

impl<'a> RlsRequest<'a> {
  /// Builds a request with RLS enabled, `SECURITY INVOKER`, and no bypass.
  pub fn new(table_id: u64, role_id: RoleId, cmd: Cmd, policy_li: &'a [RlsPolicy]) -> Self {
    Self {
      table_id,
      role_id,
      bypass_rls: false,
      is_owner: false,
      force_rls: false,
      rls_enabled: true,
      mode_a_scope: None,
      cmd,
      security: SecurityMode::Invoker,
      policy_version: 0,
      role_member_version: 0,
      invoker_role_member_li: &[],
      owner_role_member_li: &[],
      reads_column: false,
      policy_li,
    }
  }

  /// Sets `rolbypassrls`.
  #[inline]
  pub const fn with_bypass(mut self, bypass_rls: bool) -> Self {
    self.bypass_rls = bypass_rls;
    self
  }

  /// Sets table ownership.
  #[inline]
  pub const fn with_owner(mut self, is_owner: bool) -> Self {
    self.is_owner = is_owner;
    self
  }

  /// Sets `FORCE ROW LEVEL SECURITY`.
  #[inline]
  pub const fn with_force_rls(mut self, force_rls: bool) -> Self {
    self.force_rls = force_rls;
    self
  }

  /// Enables or disables RLS.
  #[inline]
  pub const fn with_rls_enabled(mut self, rls_enabled: bool) -> Self {
    self.rls_enabled = rls_enabled;
    self
  }

  /// Attaches a Mode A scope.
  #[inline]
  pub const fn with_scope(mut self, mode_a_scope: Option<ScopeId>) -> Self {
    self.mode_a_scope = mode_a_scope;
    self
  }

  /// Selects the view security context.
  #[inline]
  pub const fn with_security(mut self, security: SecurityMode) -> Self {
    self.security = security;
    self
  }

  /// Sets the catalog policy version.
  #[inline]
  pub const fn with_version(mut self, policy_version: u64) -> Self {
    self.policy_version = policy_version;
    self
  }

  /// Sets the effective role's membership version.
  #[inline]
  pub const fn with_member_version(mut self, role_member_version: u64) -> Self {
    self.role_member_version = role_member_version;
    self
  }

  /// Supplies the invoker's inherited role list.
  #[inline]
  pub const fn with_role_member_li(mut self, role_member_li: &'a [RoleId]) -> Self {
    self.invoker_role_member_li = role_member_li;
    self
  }

  /// Supplies a definer view owner's inherited role list.
  #[inline]
  pub const fn with_owner_role_member_li(mut self, role_member_li: &'a [RoleId]) -> Self {
    self.owner_role_member_li = role_member_li;
    self
  }

  /// Marks the command as reading table columns.
  #[inline]
  pub const fn with_reads_column(mut self, reads_column: bool) -> Self {
    self.reads_column = reads_column;
    self
  }

  /// Roles inherited by the effective (invoker or definer owner) role.
  #[inline]
  pub(super) fn effective_member_li(&self) -> &[RoleId] {
    match self.security {
      SecurityMode::Invoker => self.invoker_role_member_li,
      SecurityMode::Definer { .. } => self.owner_role_member_li,
    }
  }
}

/// Prepared-plan cache key.
///
/// A cached plan is reusable only for the same effective role, membership set,
/// `BYPASSRLS`/RLS decision, table, command and catalog policy version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PlanCacheKey {
  /// Effective role after view security handling.
  pub role_id: RoleId,
  /// Whether row policies are bypassed.
  pub bypass_rls: bool,
  /// Catalog policy version.
  pub policy_version: u64,
  /// Mode A scope baked into the compiled predicates.
  pub mode_a_scope: Option<ScopeId>,
  /// Logical table of the plan.
  pub table_id: u64,
  /// Statement shape.
  pub cmd: Cmd,
  /// Whether row security is enabled on the table.
  pub rls_enabled: bool,
  /// Version of the effective role's membership set.
  pub role_member_version: u64,
}
