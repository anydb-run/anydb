//! Protocol-neutral row-security policy selection.
//!
//! A policy is selected by its typed [`PolicyCommand`], its role list and its
//! enabled flag; nothing here depends on PostgreSQL syntax. The binder turns
//! the selected `USING` and `WITH CHECK` text into predicates, so a
//! non-PostgreSQL dialect can enforce the same catalog policies without
//! reaching into `db/pg/binder`.
//!
//! Combination follows SQL: every permissive policy is OR-ed and every
//! restrictive policy is AND-ed over that result.

use anydb_sql_ir::PolicyCommand;

use crate::catalog::{PolicyMeta, TableSnapshot};

/// Policies one statement enforces, split by combination rule.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PolicySelection<'a> {
  /// Policies combined with `OR`.
  pub permissive_li: Vec<&'a PolicyMeta>,
  /// Policies combined with `AND` over the permissive result.
  pub restrictive_li: Vec<&'a PolicyMeta>,
}

impl<'a> PolicySelection<'a> {
  /// Whether no policy applies.
  pub fn is_empty(&self) -> bool {
    self.permissive_li.is_empty() && self.restrictive_li.is_empty()
  }

  /// Total number of selected policies.
  pub fn len(&self) -> usize {
    self.permissive_li.len() + self.restrictive_li.len()
  }

  /// `USING` predicates in evaluation order: permissive policies first.
  pub fn using_expr_li(&self) -> impl Iterator<Item = &'a str> {
    self
      .iter()
      .filter_map(|policy| policy.using_expr.as_ref().map(|expr| expr.as_str()))
  }

  /// `WITH CHECK` predicates in evaluation order: permissive policies first.
  ///
  /// A policy without `WITH CHECK` reuses its `USING` predicate, matching
  /// PostgreSQL where omitting the check clause does not relax the write path.
  pub fn check_expr_li(&self) -> impl Iterator<Item = &'a str> {
    self.iter().filter_map(|policy| {
      policy
        .check_expr
        .as_ref()
        .or(policy.using_expr.as_ref())
        .map(|expr| expr.as_str())
    })
  }

  /// Selected policies in evaluation order.
  pub fn iter(&self) -> impl Iterator<Item = &'a PolicyMeta> {
    self
      .permissive_li
      .iter()
      .chain(self.restrictive_li.iter())
      .copied()
  }
}

/// Whether `policy` applies to `command` and `user`.
///
/// An empty role list or the literal `public` role applies to every user;
/// otherwise the user must be named directly or hold membership in the named
/// role.
pub fn policy_applies(
  policy: &PolicyMeta,
  command: PolicyCommand,
  user: &str,
  is_member: impl Fn(&str, &str) -> bool,
) -> bool {
  if !policy.enabled {
    return false;
  }
  if policy.command != PolicyCommand::All && policy.command != command {
    return false;
  }
  policy.role_li.is_empty()
    || policy.role_li.iter().any(|role| {
      role.as_str().eq_ignore_ascii_case("public")
        || role.as_str() == user
        || is_member(user, role.as_str())
    })
}

/// Selects the policies `command` must enforce for `user`.
///
/// `is_member(user, role)` reports transitive role membership; pass a closure
/// that returns `false` when the catalog carries no membership graph.
pub fn select_policy<'a>(
  table: &'a TableSnapshot,
  command: PolicyCommand,
  user: &str,
  is_member: impl Fn(&str, &str) -> bool,
) -> PolicySelection<'a> {
  let mut selection = PolicySelection::default();
  for policy in table.enabled_policy_li() {
    if !policy_applies(policy, command, user, &is_member) {
      continue;
    }
    if policy.permissive {
      selection.permissive_li.push(policy);
    } else {
      selection.restrictive_li.push(policy);
    }
  }
  selection
}
