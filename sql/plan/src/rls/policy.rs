//! Catalog policy rows.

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
}
