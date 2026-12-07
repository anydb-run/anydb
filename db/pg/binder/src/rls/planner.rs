//! Stateless policy compiler.

use anydb_base::RoleId;

use super::{
  CheckBranch, Cmd, PlanCacheKey, PolicyCmd, RlsError, RlsExpr, RlsPlan, RlsRequest, RlsResult,
  SecurityBarrier,
};

pub struct RlsPlanner;

impl RlsPlanner {
  /// Compiles the plan of one statement.
  pub fn compile(req: &RlsRequest<'_>) -> RlsResult<RlsPlan> {
    let effective_role = req.security.effective_role(req.role_id);
    // A definer view runs with the owner's privilege flags, never the caller's.
    let (bypass_rls, is_owner) = req
      .security
      .effective_privilege(req.bypass_rls, req.is_owner);
    let bypass = bypass_rls || (is_owner && !req.force_rls);
    let effective_bypass = bypass || !req.rls_enabled;
    let member_li = req.effective_member_li();
    let cache_key = PlanCacheKey {
      role_id: effective_role,
      bypass_rls: effective_bypass,
      policy_version: req.policy_version,
      mode_a_scope: req.mode_a_scope,
      table_id: req.table_id,
      cmd: req.cmd,
      rls_enabled: req.rls_enabled,
      role_member_version: req.role_member_version,
    };
    let scope = req.mode_a_scope.map(RlsExpr::Scope);
    if effective_bypass {
      let branch_using_li = req
        .cmd
        .using_cmd_li(req.reads_column)
        .iter()
        .filter_map(|sub| scope_with(scope.clone(), None).map(|expr| (*sub, expr)))
        .collect::<Vec<_>>();
      let branch_check_li = req
        .cmd
        .check_cmd_li()
        .iter()
        .filter_map(|sub| {
          scope_with(scope.clone(), None).map(|expr| CheckBranch {
            cmd: *sub,
            expr,
            permissive_policy_id: None,
            restrictive_policy_id: None,
            explicit_false_policy_id: None,
          })
        })
        .collect::<Vec<_>>();
      // For `MERGE`, the overall target scan filter only applies `SELECT`
      // policies; the other actions stay separated in `branch_using_li`.
      let using = if req.cmd == Cmd::Merge {
        branch_using_li
          .iter()
          .find(|(cmd, _)| *cmd == PolicyCmd::Select)
          .map(|(_, expr)| expr.clone())
      } else {
        combine_branch(&branch_using_li)
      };
      let check = combine_check(&branch_check_li);
      let barrier = SecurityBarrier::new(using.as_ref().unwrap_or(&RlsExpr::True));
      return Ok(RlsPlan {
        using,
        check,
        branch_using_li,
        branch_check_li,
        scope,
        barrier,
        cache_key,
        effective_role,
        applied_policy_li: Vec::new(),
        bypassed: true,
        security: req.security,
        check_err: None,
      });
    }
    let mut applied_policy_li = Vec::new();
    let mut branch_using_li = Vec::new();
    for sub_cmd in req.cmd.using_cmd_li(req.reads_column) {
      let expr = Self::compile_using_for(
        req,
        *sub_cmd,
        effective_role,
        member_li,
        &mut applied_policy_li,
      );
      if let Some(combined) = scope_with(scope.clone(), Some(expr)) {
        branch_using_li.push((*sub_cmd, combined));
      }
    }
    let mut branch_check_li = Vec::new();
    for sub_cmd in req.cmd.check_cmd_li() {
      let Some(mut branch) = Self::compile_check_for(
        req,
        *sub_cmd,
        effective_role,
        member_li,
        &mut applied_policy_li,
      ) else {
        continue;
      };
      branch.expr = scope_with(scope.clone(), Some(branch.expr)).unwrap_or(RlsExpr::True);
      branch_check_li.push(branch);
    }
    let using = if req.cmd == Cmd::Merge {
      branch_using_li
        .iter()
        .find(|(cmd, _)| *cmd == PolicyCmd::Select)
        .map(|(_, expr)| expr.clone())
    } else {
      combine_branch(&branch_using_li)
    };
    let check = combine_check(&branch_check_li);
    let check_err = combined_check_err(&branch_check_li);
    let barrier = SecurityBarrier::new(using.as_ref().unwrap_or(&RlsExpr::True));
    applied_policy_li.sort_unstable();
    applied_policy_li.dedup();
    Ok(RlsPlan {
      using,
      check,
      branch_using_li,
      branch_check_li,
      scope,
      barrier,
      cache_key,
      effective_role,
      applied_policy_li,
      bypassed: false,
      security: req.security,
      check_err,
    })
  }

  /// Compiles the `USING` list of one policy command.
  pub(super) fn compile_using_for(
    req: &RlsRequest<'_>,
    sub_cmd: PolicyCmd,
    role: RoleId,
    member_li: &[RoleId],
    applied: &mut Vec<u64>,
  ) -> RlsExpr {
    let mut permissive_li = Vec::new();
    let mut restrictive_li = Vec::new();
    for policy in req.policy_li {
      if policy.table_id != req.table_id
        || !policy.applies_to_role(role, member_li)
        || !Self::matches_cmd(policy.cmd, sub_cmd)
      {
        continue;
      }
      let Some(expr) = policy.using_expr_scoped() else {
        continue;
      };
      applied.push(policy.id);
      if policy.is_permissive {
        permissive_li.push(expr);
      } else {
        restrictive_li.push(expr);
      }
    }
    let permissive = if permissive_li.is_empty() {
      RlsExpr::False
    } else {
      RlsExpr::or_li(permissive_li)
    };
    RlsExpr::and_li(vec![permissive, RlsExpr::and_li(restrictive_li)])
  }

  /// Compiles one sub-command's `WITH CHECK` list.
  ///
  /// A policy whose effective check qual is `None` is skipped, exactly like
  /// `compile_using_for` skips a policy without `USING`; zero contributing
  /// permissive policies therefore yield default-deny.
  pub(super) fn compile_check_for(
    req: &RlsRequest<'_>,
    sub_cmd: PolicyCmd,
    role: RoleId,
    member_li: &[RoleId],
    applied: &mut Vec<u64>,
  ) -> Option<CheckBranch> {
    let mut permissive_li = Vec::new();
    let mut restrictive_li = Vec::new();
    let mut permissive_policy_id = None;
    let mut restrictive_policy_id = None;
    let mut explicit_false_policy_id = None;
    for policy in req.policy_li {
      if policy.table_id != req.table_id
        || !policy.applies_to_role(role, member_li)
        || !Self::matches_cmd(policy.cmd, sub_cmd)
      {
        continue;
      }
      let Some(expr) = policy.check_of(sub_cmd) else {
        continue;
      };
      applied.push(policy.id);
      if expr.is_false() && explicit_false_policy_id.is_none() {
        explicit_false_policy_id = Some(policy.id);
      }
      if policy.is_permissive {
        permissive_policy_id.get_or_insert(policy.id);
        permissive_li.push(expr);
      } else {
        restrictive_policy_id.get_or_insert(policy.id);
        restrictive_li.push(expr);
      }
    }
    let permissive = if permissive_li.is_empty() {
      RlsExpr::False
    } else {
      RlsExpr::or_li(permissive_li)
    };
    Some(CheckBranch {
      cmd: sub_cmd,
      expr: RlsExpr::and_li(vec![permissive, RlsExpr::and_li(restrictive_li)]),
      permissive_policy_id,
      restrictive_policy_id,
      explicit_false_policy_id,
    })
  }

  /// Whether a policy declared for `declared` participates in `sub_cmd`.
  #[inline]
  pub(super) fn matches_cmd(declared: PolicyCmd, sub_cmd: PolicyCmd) -> bool {
    declared == PolicyCmd::All || declared == sub_cmd
  }
}

/// Combines per-action `USING` predicates into the single conservative filter.
pub(super) fn combine_branch(branch_li: &[(PolicyCmd, RlsExpr)]) -> Option<RlsExpr> {
  if branch_li.is_empty() {
    return None;
  }
  Some(RlsExpr::and_li(
    branch_li.iter().map(|(_, expr)| expr.clone()).collect(),
  ))
}

/// Combines per-action `WITH CHECK` branches into one conservative filter.
pub(super) fn combine_check(branch_li: &[CheckBranch]) -> Option<RlsExpr> {
  if branch_li.is_empty() {
    return None;
  }
  Some(RlsExpr::and_li(
    branch_li.iter().map(|branch| branch.expr.clone()).collect(),
  ))
}

/// Error reported when the combined check rejects a row.
pub(super) fn combined_check_err(branch_li: &[CheckBranch]) -> Option<RlsError> {
  if branch_li.is_empty() {
    return None;
  }
  Some(
    branch_li
      .iter()
      .find(|branch| branch.permissive_policy_id.is_none())
      .map_or_else(
        || {
          branch_li
            .iter()
            .find_map(|branch| branch.explicit_false_policy_id)
            .map(|policy_id| RlsError::PolicyViolation { policy_id })
            .or_else(|| {
              branch_li
                .iter()
                .find_map(|branch| branch.restrictive_policy_id)
                .map(|policy_id| RlsError::PolicyViolation { policy_id })
            })
            .or_else(|| {
              branch_li
                .iter()
                .find_map(|branch| branch.permissive_policy_id)
                .map(|policy_id| RlsError::PolicyViolation { policy_id })
            })
            .unwrap_or(RlsError::DefaultDeny)
        },
        |branch| branch.error(),
      ),
  )
}

/// Adds the scope conjunct to a policy predicate when one exists.
pub(super) fn scope_with(scope: Option<RlsExpr>, policy: Option<RlsExpr>) -> Option<RlsExpr> {
  match (scope, policy) {
    (None, None) => None,
    (Some(scope), None) => Some(scope),
    (None, Some(policy)) => Some(policy),
    (Some(scope), Some(policy)) => Some(RlsExpr::and_li(vec![scope, policy])),
  }
}
