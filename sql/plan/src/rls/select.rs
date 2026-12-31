//! Protocol-neutral row-security policy selection and evaluation.
//!
//! A policy is selected by its typed [`PolicyCommand`], its role list and its
//! enabled flag; nothing here depends on PostgreSQL syntax. The binder turns
//! the selected `USING` and `WITH CHECK` text into predicates, so a
//! non-PostgreSQL dialect can enforce the same catalog policies without
//! reaching into `db/pg/binder`.
//!
//! Combination follows SQL: every permissive policy is OR-ed and every
//! restrictive policy is AND-ed over that result. A command with no applicable
//! permissive policy is default-deny, never "allow everything because the list
//! is empty".

use anydb_sql_ir::PolicyCommand;

use super::{Cmd, RlsPolicy};
use crate::catalog::{PolicyMeta, TableSnapshot};

/// View security context: `SECURITY INVOKER` runs as the caller, while
/// `SECURITY DEFINER` runs as the view owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SecurityMode<'a> {
  /// `SECURITY INVOKER`.
  Invoker,
  /// `SECURITY DEFINER`, which uses the owner's identity and privilege flags.
  Definer {
    /// Owner whose policies and role memberships apply.
    owner: &'a str,
    /// `rolbypassrls` of the owner.
    owner_bypass_rls: bool,
    /// Whether the owner owns the table.
    owner_is_owner: bool,
  },
}

impl<'a> SecurityMode<'a> {
  /// Builds a `SECURITY INVOKER` context.
  pub const fn invoker() -> Self {
    Self::Invoker
  }

  /// Builds a `SECURITY DEFINER` context from the owner's privilege flags.
  pub const fn definer(owner: &'a str, owner_bypass_rls: bool, owner_is_owner: bool) -> Self {
    Self::Definer {
      owner,
      owner_bypass_rls,
      owner_is_owner,
    }
  }

  /// Identity whose policies apply.
  #[inline]
  pub const fn effective_user(self, invoker: &'a str) -> &'a str {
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

/// Final state of one policy evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PolicyState {
  /// Row security is disabled, or the role may bypass it.
  Bypass,
  /// At least one permissive policy applies.
  Applied,
  /// Row security applies but no permissive policy authorizes the command.
  #[default]
  DefaultDeny,
}

/// Policies one command enforces, split by combination rule.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PolicySelection<'a> {
  /// Final state of this selection.
  pub state: PolicyState,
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

  /// Whether row security denies every row for this command.
  #[inline]
  pub const fn is_default_deny(&self) -> bool {
    matches!(self.state, PolicyState::DefaultDeny)
  }

  /// `USING` predicates of the permissive policies, combined with `OR`.
  pub fn permissive_using_li(&self) -> impl Iterator<Item = &'a str> + '_ {
    self.permissive_li.iter().copied().filter_map(using_expr)
  }

  /// `USING` predicates of the restrictive policies, combined with `AND` over
  /// the permissive result.
  pub fn restrictive_using_li(&self) -> impl Iterator<Item = &'a str> + '_ {
    self.restrictive_li.iter().copied().filter_map(using_expr)
  }

  /// `WITH CHECK` predicates of the permissive policies, combined with `OR`.
  ///
  /// A policy without `WITH CHECK` reuses its `USING` predicate only when the
  /// policy command is `ALL` or `UPDATE`, matching PostgreSQL. An `INSERT`
  /// policy never falls back: its `USING` clause filters conflict targets, not
  /// the rows it inserts.
  pub fn permissive_check_li(&self) -> impl Iterator<Item = &'a str> + '_ {
    self.permissive_li.iter().copied().filter_map(check_expr)
  }

  /// `WITH CHECK` predicates of the restrictive policies, combined with `AND`
  /// over the permissive result.
  pub fn restrictive_check_li(&self) -> impl Iterator<Item = &'a str> + '_ {
    self.restrictive_li.iter().copied().filter_map(check_expr)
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

/// `USING` text of one policy.
fn using_expr(policy: &PolicyMeta) -> Option<&str> {
  policy.using_expr.as_ref().map(|expr| expr.as_str())
}

/// Effective `WITH CHECK` text of one policy.
fn check_expr(policy: &PolicyMeta) -> Option<&str> {
  if let Some(expr) = &policy.check_expr {
    return Some(expr.as_str());
  }
  match policy.command {
    PolicyCommand::All | PolicyCommand::Update => {
      policy.using_expr.as_ref().map(|expr| expr.as_str())
    }
    PolicyCommand::Select | PolicyCommand::Insert | PolicyCommand::Delete => None,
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

/// Combination side of one policy row, as the shared selection engine reads it.
pub(crate) trait PolicyRow {
  /// Whether the row is permissive (`OR`) rather than restrictive (`AND`).
  fn is_permissive(&self) -> bool;
}

impl PolicyRow for PolicyMeta {
  #[inline]
  fn is_permissive(&self) -> bool {
    self.permissive
  }
}

impl PolicyRow for RlsPolicy {
  #[inline]
  fn is_permissive(&self) -> bool {
    self.is_permissive
  }
}

/// One contributing policy row with its extracted predicate.
#[derive(Debug, Clone)]
pub(crate) struct QualRef<'a, P, Q> {
  /// Catalog position, keeping cross-group order deterministic for error
  /// attribution.
  pub row_pos: usize,
  /// The contributing row.
  pub row: &'a P,
  /// Extracted predicate.
  pub qual: Q,
}

/// One sub-command's contributing policy rows, split by combination rule.
#[derive(Debug, Clone)]
pub(crate) struct RowGroup<'a, P, Q> {
  /// Rows combined with `OR`, in catalog order.
  pub permissive_li: Vec<QualRef<'a, P, Q>>,
  /// Rows combined with `AND` over the permissive result, in catalog order.
  pub restrictive_li: Vec<QualRef<'a, P, Q>>,
}

impl<'a, P, Q> Default for RowGroup<'a, P, Q> {
  fn default() -> Self {
    Self {
      permissive_li: Vec::new(),
      restrictive_li: Vec::new(),
    }
  }
}

impl<'a, P, Q> RowGroup<'a, P, Q> {
  /// Whether no permissive row authorizes the command.
  pub fn is_default_deny(&self) -> bool {
    self.permissive_li.is_empty()
  }
}

/// Whether a policy declared for `declared` also covers the `sub` command.
#[inline]
pub(crate) fn cmd_covers(declared: PolicyCommand, sub: PolicyCommand) -> bool {
  declared == PolicyCommand::All || declared == sub
}

/// The single policy-selection engine shared by the catalog-facing
/// [`select_policy`] family and the typed [`RlsPlanner`](super::RlsPlanner).
///
/// Splits the rows one sub-command enforces into the two combination groups.
/// `applicable` rejects rows excluded by command, identity or table; `qual_of`
/// extracts the contributing predicate and returns `None` for a row that
/// cannot contribute to the requested branch, so a branch with zero permissive
/// rows stays default-deny. Both groups keep catalog order and `row_pos`
/// preserves the cross-group order.
pub(crate) fn group_rows<'a, P: PolicyRow, Q>(
  row_li: impl IntoIterator<Item = &'a P>,
  applicable: impl Fn(&'a P) -> bool,
  qual_of: impl Fn(&'a P) -> Option<Q>,
) -> RowGroup<'a, P, Q> {
  let mut group = RowGroup::default();
  for (row_pos, row) in row_li.into_iter().enumerate() {
    if !applicable(row) {
      continue;
    }
    let Some(qual) = qual_of(row) else {
      continue;
    };
    let entry = QualRef { row_pos, row, qual };
    if row.is_permissive() {
      group.permissive_li.push(entry);
    } else {
      group.restrictive_li.push(entry);
    }
  }
  group
}

/// Selects the policies `command` must enforce for `user`.
///
/// `is_member(user, role)` reports transitive role membership; pass a closure
/// that returns `false` when the catalog carries no membership graph. The
/// result is [`PolicyState::DefaultDeny`] when no permissive policy applies.
pub fn select_policy<'a>(
  table: &'a TableSnapshot,
  command: PolicyCommand,
  user: &str,
  is_member: impl Fn(&str, &str) -> bool,
) -> PolicySelection<'a> {
  select_filtered(table, command, user, is_member, |_| Some(""))
}

/// Selects the policies that contribute a `USING` predicate.
///
/// A policy without a `USING` clause contributes nothing, so a table whose only
/// applicable policy is `FOR ALL ... WITH CHECK (...)` is default-deny for a
/// read instead of passing under an empty predicate list.
pub fn select_using_policy<'a>(
  table: &'a TableSnapshot,
  command: PolicyCommand,
  user: &str,
  is_member: impl Fn(&str, &str) -> bool,
) -> PolicySelection<'a> {
  select_filtered(table, command, user, is_member, |policy| {
    policy.using_expr.as_ref().map(|expr| expr.as_str())
  })
}

/// Selects the policies that contribute a `WITH CHECK` predicate.
///
/// A policy whose effective check is `None` contributes nothing, so a command
/// with only such policies is default-deny instead of silently passing.
pub fn select_check_policy<'a>(
  table: &'a TableSnapshot,
  command: PolicyCommand,
  user: &str,
  is_member: impl Fn(&str, &str) -> bool,
) -> PolicySelection<'a> {
  select_filtered(table, command, user, is_member, check_expr)
}

/// Splits the applicable policies into permissive and restrictive groups
/// through the shared [`group_rows`] engine.
///
/// `qual_of` drops policies that cannot contribute to the requested predicate,
/// so every caller gets the same default-deny rule: no permissive policy means
/// the command sees no row.
fn select_filtered<'a>(
  table: &'a TableSnapshot,
  command: PolicyCommand,
  user: &str,
  is_member: impl Fn(&str, &str) -> bool,
  qual_of: impl Fn(&'a PolicyMeta) -> Option<&'a str>,
) -> PolicySelection<'a> {
  let group = group_rows(
    table.enabled_policy_li(),
    |policy| policy_applies(policy, command, user, &is_member),
    qual_of,
  );
  let state = if group.is_default_deny() {
    PolicyState::DefaultDeny
  } else {
    PolicyState::Applied
  };
  PolicySelection {
    state,
    permissive_li: group
      .permissive_li
      .into_iter()
      .map(|entry| entry.row)
      .collect(),
    restrictive_li: group
      .restrictive_li
      .into_iter()
      .map(|entry| entry.row)
      .collect(),
  }
}

/// One statement's row-security facts.
#[derive(Debug, Clone, Copy)]
pub struct PolicyRequest<'a> {
  /// Table whose policies apply.
  pub table: &'a TableSnapshot,
  /// Statement shape.
  pub operation: Cmd,
  /// Caller identity.
  pub user: &'a str,
  /// Whether the caller holds `BYPASSRLS`.
  pub bypass_rls: bool,
  /// Whether the caller owns the table.
  pub is_owner: bool,
  /// Whether the statement reads table columns, which adds the `SELECT` fence.
  pub reads_column: bool,
  /// View security context.
  pub security: SecurityMode<'a>,
}

/// Compiled policy state of one statement.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PolicySet<'a> {
  /// Overall state of the statement.
  pub state: PolicyState,
  /// One selection per `USING` sub-command, combined with `AND`.
  pub using_li: Vec<PolicySelection<'a>>,
  /// One selection per `WITH CHECK` sub-command, combined with `AND`.
  pub check_li: Vec<PolicySelection<'a>>,
}

impl<'a> PolicySet<'a> {
  /// Whether row security is bypassed entirely.
  #[inline]
  pub const fn is_bypassed(&self) -> bool {
    matches!(self.state, PolicyState::Bypass)
  }

  /// Whether any branch denies every row.
  pub fn is_default_deny(&self) -> bool {
    matches!(self.state, PolicyState::DefaultDeny)
  }
}

/// Evaluates one statement against a table's policies.
///
/// Row security is bypassed when it is disabled on the table, when the
/// effective role holds `BYPASSRLS`, or when the table owner is exempt because
/// `FORCE ROW LEVEL SECURITY` is off. Otherwise every `USING` and `WITH CHECK`
/// sub-command is compiled separately; a branch without a permissive policy is
/// [`PolicyState::DefaultDeny`], and the whole statement is default-deny when
/// any branch is.
pub fn evaluate_policy<'a>(
  request: &PolicyRequest<'a>,
  is_member: impl Fn(&str, &str) -> bool,
) -> PolicySet<'a> {
  let table = request.table;
  let user = request.security.effective_user(request.user);
  let (bypass_rls, is_owner) = request
    .security
    .effective_privilege(request.bypass_rls, request.is_owner);
  let bypass = !table.meta.rls || bypass_rls || (is_owner && !table.meta.force_rls);
  if bypass {
    return PolicySet {
      state: PolicyState::Bypass,
      ..PolicySet::default()
    };
  }
  let using_li: Vec<PolicySelection<'a>> = request
    .operation
    .using_cmd_li(request.reads_column)
    .iter()
    .map(|command| select_using_policy(table, *command, user, &is_member))
    .collect();
  let check_li: Vec<PolicySelection<'a>> = request
    .operation
    .check_cmd_li()
    .iter()
    .map(|command| select_check_policy(table, *command, user, &is_member))
    .collect();
  let denied = using_li
    .iter()
    .chain(check_li.iter())
    .any(PolicySelection::is_default_deny);
  PolicySet {
    state: if denied {
      PolicyState::DefaultDeny
    } else {
      PolicyState::Applied
    },
    using_li,
    check_li,
  }
}
