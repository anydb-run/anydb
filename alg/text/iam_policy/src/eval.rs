//! Policy evaluation engine with explicit-Deny precedence.

use byte_wild::Fold;

use crate::compile::{
  CompiledPolicy, CompiledStatement, CondEntry, CondRule, Effect, PatternRule, PrincipalRule,
};

/// Result of evaluating a compiled policy against an authorization request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Decision {
  /// At least one matching `Deny` statement matched the request.
  ExplicitDeny,
  /// No `Deny` matched and at least one non-suppressed `Allow` statement matched.
  ExplicitAllow,
  /// No statement matched (caller falls back to default RBAC or implicit deny).
  Default,
}

/// Request attributes queried statically during policy evaluation.
pub trait EvalContext {
  /// Returns all namespace-qualified canonical principal identifiers for the
  /// requesting caller (for example, `arn:aws:iam::<account>:user/<id>` or
  /// `tenant-<account>`), avoiding bare ambiguous numeric IDs across layers.
  fn principal_candidates(&self) -> &[&str];

  /// Resolves an ASCII-lowercased `Condition` context key for the current request.
  fn condition_value(&self, key: &str) -> Option<&str>;
}

fn eval_principal(rule: &PrincipalRule, candidates: &[&str]) -> bool {
  let patterns = match rule {
    PrincipalRule::Wildcard => return true,
    PrincipalRule::Match(pats) | PrincipalRule::NotMatch(pats) => pats,
  };
  let any_match = patterns
    .iter()
    .any(|pat| candidates.iter().any(|candidate| *candidate == pat));
  match rule {
    PrincipalRule::Wildcard => true,
    PrincipalRule::Match(_) => any_match,
    PrincipalRule::NotMatch(_) => !any_match,
  }
}

fn eval_pattern_rule(rule: &PatternRule, value: &str, fold: Fold) -> bool {
  match rule {
    PatternRule::None => false,
    PatternRule::Include(pats) => pats.iter().any(|pat| pat.matches(value, fold)),
    PatternRule::Exclude(pats) => !pats.iter().any(|pat| pat.matches(value, fold)),
  }
}

fn eval_conditions(entries: &[CondEntry], ctx: &impl EvalContext) -> bool {
  for entry in entries {
    let Some(actual) = ctx.condition_value(&entry.key) else {
      return false;
    };
    let ok = match &entry.rule {
      CondRule::Equals(vals) => vals.iter().any(|v| actual == v),
      CondRule::NotEquals(vals) => vals.iter().all(|v| actual != v),
      CondRule::EqualsIgnoreCase(vals) => vals.iter().any(|v| actual.eq_ignore_ascii_case(v)),
      CondRule::NotEqualsIgnoreCase(vals) => vals.iter().all(|v| !actual.eq_ignore_ascii_case(v)),
      CondRule::Like(pats) => pats.iter().any(|p| p.matches(actual, Fold::None)),
      CondRule::NotLike(pats) => pats.iter().all(|p| !p.matches(actual, Fold::None)),
    };
    if !ok {
      return false;
    }
  }
  true
}

fn statement_matches(
  stmt: &CompiledStatement,
  action: &str,
  resource: &str,
  ctx: &impl EvalContext,
) -> bool {
  eval_principal(&stmt.principal, ctx.principal_candidates())
    && eval_pattern_rule(&stmt.action, action, Fold::Ascii)
    && eval_pattern_rule(&stmt.resource, resource, Fold::None)
    && eval_conditions(&stmt.conditions, ctx)
}

/// Evaluates `policy` against `(action, resource, ctx)` with explicit-Deny priority.
///
/// When `restrict_public` is `true`, public `Allow` statements (`Principal: "*"`
/// or `NotPrincipal`) are skipped while `Deny` statements remain enforced.
#[must_use]
pub fn evaluate(
  policy: &CompiledPolicy,
  action: &str,
  resource: &str,
  restrict_public: bool,
  ctx: &impl EvalContext,
) -> Decision {
  for stmt in policy.statements() {
    if stmt.effect == Effect::Deny && statement_matches(stmt, action, resource, ctx) {
      return Decision::ExplicitDeny;
    }
  }

  for stmt in policy.statements() {
    if stmt.effect == Effect::Allow {
      if restrict_public && stmt.is_public_principal {
        continue;
      }
      if statement_matches(stmt, action, resource, ctx) {
        return Decision::ExplicitAllow;
      }
    }
  }

  Decision::Default
}
