//! Pushdown barrier and per-action check branches.

use super::{PolicyCmd, RlsError, RlsExpr};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecurityBarrier {
  /// Leakproof policy predicates safe to push into storage.
  pub pushdown: RlsExpr,
  /// Policy predicates that must run locally above the barrier.
  pub local: RlsExpr,
  /// Whether a barrier node is required at all.
  pub barrier: bool,
}

impl SecurityBarrier {
  /// Builds the barrier of one effective `USING` expression.
  pub fn new(using: &RlsExpr) -> Self {
    let (pushdown, local) = using.split_pushdown();
    let barrier = !local.is_true();
    Self {
      pushdown,
      local,
      barrier,
    }
  }

  /// Bypass barrier: everything is pushdown-safe.
  #[inline]
  pub fn bypass() -> Self {
    Self {
      pushdown: RlsExpr::True,
      local: RlsExpr::True,
      barrier: false,
    }
  }

  /// Plans one user qualifier against the barrier.
  ///
  /// The result keeps policy-local and user-local predicates in separate
  /// stages, so a non-leakproof user qualifier can never be evaluated on a row
  /// the policy-local stage still hides.
  pub fn plan_user(&self, user: RlsExpr) -> FilterPlan {
    let (user_push, user_local) = user.split_pushdown();
    let policy_local = self.local.clone();
    let barrier = !policy_local.is_true() || !user_local.is_true();
    FilterPlan {
      pushdown: RlsExpr::and_li(vec![self.pushdown.clone(), user_push]),
      policy_local,
      user_local,
      barrier,
    }
  }
}

/// One split of user and policy predicates by pushdown eligibility.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FilterPlan {
  /// Leakproof policy and user predicates safe to evaluate in storage.
  pub pushdown: RlsExpr,
  /// Non-leakproof policy predicates strictly below the security barrier.
  pub policy_local: RlsExpr,
  /// Non-leakproof user predicates strictly above the security barrier.
  pub user_local: RlsExpr,
  /// Whether the merged plan needs a barrier node.
  pub barrier: bool,
}

/// One per-action `WITH CHECK` branch with accurate policy attribution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckBranch {
  /// Action this branch validates.
  pub cmd: PolicyCmd,
  /// Combined check expression, including any Mode A scope.
  pub expr: RlsExpr,
  /// First permissive policy that contributed a check qualifier.
  pub permissive_policy_id: Option<u64>,
  /// First restrictive policy that contributed a check qualifier.
  pub restrictive_policy_id: Option<u64>,
  /// First policy whose effective check expression is explicitly `FALSE`.
  pub explicit_false_policy_id: Option<u64>,
}

impl CheckBranch {
  /// Error reported when this branch rejects a row.
  pub(super) fn error(&self) -> RlsError {
    if self.permissive_policy_id.is_none() {
      return RlsError::DefaultDeny;
    }
    if let Some(policy_id) = self.explicit_false_policy_id {
      return RlsError::PolicyViolation { policy_id };
    }
    if let Some(policy_id) = self.restrictive_policy_id {
      return RlsError::PolicyViolation { policy_id };
    }
    match self.permissive_policy_id {
      Some(policy_id) => RlsError::PolicyViolation { policy_id },
      None => RlsError::DefaultDeny,
    }
  }
}
