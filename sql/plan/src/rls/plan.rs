//! Compiled plans, evaluation and row contexts.

use anydb_base::{RoleId, SQLSTATE_INSUFFICIENT_PRIVILEGE};
use ihash::HashMap;

use super::{
  CheckBranch, Cmd, PlanCacheKey, PolicyCmd, RlsError, RlsExpr, RlsResult, RlsSecurity,
  SecurityBarrier,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RlsPlan {
  /// Effective `USING` filter.
  pub using: Option<RlsExpr>,
  /// Effective `WITH CHECK` filter.
  pub check: Option<RlsExpr>,
  /// Per-action `USING` predicates.
  pub branch_using_li: Vec<(PolicyCmd, RlsExpr)>,
  /// Per-action `WITH CHECK` branches.
  pub branch_check_li: Vec<CheckBranch>,
  /// Pushdown split of [`Self::using`].
  pub barrier: SecurityBarrier,
  /// Prepared-plan cache key.
  pub cache_key: PlanCacheKey,
  /// Role whose policies were selected.
  pub effective_role: RoleId,
  /// Policies that contributed an expression.
  pub applied_policy_li: Vec<u64>,
  /// Whether row policies were bypassed by privilege, ownership or `rls_enabled=false`.
  pub bypassed: bool,
  /// View security context.
  pub security: RlsSecurity,
  /// Error reported when the combined check rejects a row.
  pub(super) check_err: Option<RlsError>,
}

impl RlsPlan {
  /// Evaluates the `USING` filter for one existing row.
  pub fn visible(&self, row: &RlsRow) -> RlsResult<bool> {
    match &self.using {
      Some(expr) => expr.eval(row),
      None => Ok(true),
    }
  }

  /// Enforces the `WITH CHECK` filter for one new row.
  pub fn enforce_check(&self, row: &RlsRow) -> RlsResult<()> {
    let Some(expr) = &self.check else {
      return Ok(());
    };
    if expr.eval(row)? {
      return Ok(());
    }
    Err(self.check_err.clone().unwrap_or(RlsError::DefaultDeny))
  }

  /// Evaluates one action's `USING` predicate for an existing row.
  pub fn visible_branch(&self, branch: PolicyCmd, row: &RlsRow) -> RlsResult<bool> {
    match self.branch_using_li.iter().find(|(cmd, _)| *cmd == branch) {
      Some((_, expr)) => expr.eval(row),
      None => Ok(true),
    }
  }

  /// Enforces one action's `WITH CHECK` predicate for a new row.
  pub fn enforce_branch(&self, branch: PolicyCmd, row: &RlsRow) -> RlsResult<()> {
    let Some(descriptor) = self.branch_check_li.iter().find(|item| item.cmd == branch) else {
      return Ok(());
    };
    if descriptor.expr.eval(row)? {
      return Ok(());
    }
    Err(descriptor.error())
  }

  /// Full statement boundary: enforce `WITH CHECK` whenever the command writes.
  pub fn enforce(&self, cmd: Cmd, row: &RlsRow) -> RlsResult<()> {
    if cmd.needs_check() {
      self.enforce_check(row)
    } else {
      Ok(())
    }
  }

  /// SQLSTATE exposed by a failed check.
  #[inline]
  pub const fn sqlstate(&self) -> &'static str {
    SQLSTATE_INSUFFICIENT_PRIVILEGE
  }
}

/// Partially evaluated row: predicate values.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RlsRow {
  /// Value of every predicate referenced by the plan.
  pub pred_li: HashMap<Box<str>, bool>,
}

impl RlsRow {
  /// Creates an empty row context.
  #[inline]
  pub fn new() -> Self {
    Self::default()
  }

  /// Records one predicate value.
  #[inline]
  pub fn set(&mut self, name: impl Into<Box<str>>, value: bool) -> &mut Self {
    self.pred_li.insert(name.into(), value);
    self
  }

  /// Records one predicate value and returns the row by value.
  #[inline]
  pub fn with_pred(mut self, name: impl Into<Box<str>>, value: bool) -> Self {
    self.set(name, value);
    self
  }
}
