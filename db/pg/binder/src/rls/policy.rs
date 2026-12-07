//! Catalog policy rows and view security modes.

use anydb_base::RoleId;

use super::{PolicyCmd, RlsExpr};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RlsPolicy {
  /// Catalog identifier.
  pub id: u64,
  /// Logical table identifier.
  pub table_id: u64,
  /// Commands this policy applies to.
  pub cmd: PolicyCmd,
  /// Whether the policy is permissive (`OR`) or restrictive (`AND`).
  pub is_permissive: bool,
  /// Roles the policy applies to; empty means `PUBLIC`.
  pub role_li: Vec<RoleId>,
  /// `USING` predicate for existing rows.
  pub using_expr: Option<RlsExpr>,
  /// `WITH CHECK` predicate for new rows.
  pub with_check_expr: Option<RlsExpr>,
  /// Whether the catalog marks this policy `LEAKPROOF`.
  pub is_leakproof: bool,
}

impl RlsPolicy {
  /// Builds a permissive policy with no expressions.
  pub fn permissive(id: u64, table_id: u64, cmd: PolicyCmd) -> Self {
    Self {
      id,
      table_id,
      cmd,
      is_permissive: true,
      role_li: Vec::new(),
      using_expr: None,
      with_check_expr: None,
      is_leakproof: false,
    }
  }

  /// Builds a restrictive policy.
  pub fn restrictive(id: u64, table_id: u64, cmd: PolicyCmd) -> Self {
    let mut out = Self::permissive(id, table_id, cmd);
    out.is_permissive = false;
    out
  }

  /// Restricts the policy to an explicit role list.
  #[inline]
  pub fn with_role_li(mut self, role_li: Vec<RoleId>) -> Self {
    self.role_li = role_li;
    self
  }

  /// Attaches the `USING` expression.
  #[inline]
  pub fn with_using(mut self, using_expr: RlsExpr) -> Self {
    self.using_expr = Some(using_expr);
    self
  }

  /// Attaches the `WITH CHECK` expression.
  #[inline]
  pub fn with_check(mut self, with_check_expr: RlsExpr) -> Self {
    self.with_check_expr = Some(with_check_expr);
    self
  }

  /// Marks the whole policy `LEAKPROOF`.
  #[inline]
  pub const fn leakproof(mut self) -> Self {
    self.is_leakproof = true;
    self
  }

  /// Whether the policy applies to `role` or one of its inherited roles.
  #[inline]
  pub fn applies_to_role(&self, role: RoleId, member_li: &[RoleId]) -> bool {
    self.role_li.is_empty()
      || self.role_li.contains(&role)
      || member_li.iter().any(|member| self.role_li.contains(member))
  }

  /// `USING` expression when declared; policies without `USING` grant no read access.
  pub(super) fn using_expr_scoped(&self) -> Option<RlsExpr> {
    let expr = self.using_expr.clone()?;
    Some(if self.is_leakproof {
      expr.into_leakproof()
    } else {
      expr
    })
  }

  /// Effective `WITH CHECK` expression, or `None` when the policy has no qual.
  ///
  /// A NULL check qual is skipped, matching PostgreSQL 19
  /// `add_with_check_options`; the `USING` fallback only applies to an
  /// `ALL` policy or an `UPDATE` sub-command, never to `INSERT`.
  pub(super) fn check_of(&self, sub_cmd: PolicyCmd) -> Option<RlsExpr> {
    let expr = match &self.with_check_expr {
      Some(expr) => expr.clone(),
      None => {
        if self.cmd != PolicyCmd::All && sub_cmd != PolicyCmd::Update {
          return None;
        }
        self.using_expr.clone()?
      }
    };
    Some(if self.is_leakproof {
      expr.into_leakproof()
    } else {
      expr
    })
  }
}

/// View security context: `SECURITY INVOKER` runs as the caller, while
/// `SECURITY DEFINER` runs as the view owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SecurityMode {
  /// `SECURITY INVOKER`.
  #[default]
  Invoker,
  /// `SECURITY DEFINER`.
  Definer {
    /// Owner whose privileges, role memberships and policies apply.
    owner: RoleId,
    /// `rolbypassrls` of `owner`.
    owner_bypass_rls: bool,
    /// Whether `owner` owns the table.
    owner_is_owner: bool,
  },
}

impl SecurityMode {
  /// Builds a `SECURITY DEFINER` context from the owner's privilege flags.
  #[inline]
  pub const fn definer(owner: RoleId, owner_bypass_rls: bool, owner_is_owner: bool) -> Self {
    Self::Definer {
      owner,
      owner_bypass_rls,
      owner_is_owner,
    }
  }

  /// Role whose policies apply inside the view.
  #[inline]
  pub const fn effective_role(self, invoker: RoleId) -> RoleId {
    match self {
      Self::Invoker => invoker,
      Self::Definer { owner, .. } => owner,
    }
  }

  /// Privilege flags that apply inside the view.
  ///
  /// An invoker context keeps the caller's flags; a definer context uses the
  /// owner's flags and never the caller's.
  #[inline]
  pub const fn effective_privilege(self, bypass_rls: bool, is_owner: bool) -> (bool, bool) {
    match self {
      Self::Invoker => (bypass_rls, is_owner),
      Self::Definer {
        owner_bypass_rls,
        owner_is_owner,
        ..
      } => (owner_bypass_rls, owner_is_owner),
    }
  }
}
