//! Pushdown barrier split for row-level security predicates.

use super::RlsExpr;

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
