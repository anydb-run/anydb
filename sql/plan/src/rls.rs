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

use crate::catalog::{PolicyMeta, TableSnapshot};

/// Statement command, including the composite forms that span several policy
/// commands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PolicyOp {
  /// `SELECT`.
  Select,
  /// `INSERT`.
  Insert,
  /// `UPDATE`.
  Update,
  /// `DELETE`.
  Delete,
  /// `MERGE`, which can insert, update and delete.
  Merge,
  /// `INSERT ... ON CONFLICT DO UPDATE`.
  InsertOnConflict,
}

impl PolicyOp {
  /// Policy commands whose `USING` predicate filters existing rows.
  ///
  /// An `UPDATE`, `DELETE` or `ON CONFLICT` that reads table columns also runs
  /// the matching `SELECT` policies, exactly like PostgreSQL.
  pub const fn using_cmd_li(self, reads_column: bool) -> &'static [PolicyCommand] {
    match self {
      Self::Select => &[PolicyCommand::Select],
      Self::Update => {
        if reads_column {
          &[PolicyCommand::Select, PolicyCommand::Update]
        } else {
          &[PolicyCommand::Update]
        }
      }
      Self::Delete => {
        if reads_column {
          &[PolicyCommand::Select, PolicyCommand::Delete]
        } else {
          &[PolicyCommand::Delete]
        }
      }
      Self::Merge => &[
        PolicyCommand::Select,
        PolicyCommand::Update,
        PolicyCommand::Delete,
      ],
      Self::InsertOnConflict => {
        if reads_column {
          &[PolicyCommand::Select, PolicyCommand::Update]
        } else {
          &[PolicyCommand::Update]
        }
      }
      Self::Insert => &[],
    }
  }

  /// Policy commands whose `WITH CHECK` predicate validates new rows.
  pub const fn check_cmd_li(self) -> &'static [PolicyCommand] {
    match self {
      Self::Insert => &[PolicyCommand::Insert],
      Self::Update => &[PolicyCommand::Update],
      Self::Merge | Self::InsertOnConflict => &[PolicyCommand::Insert, PolicyCommand::Update],
      Self::Select | Self::Delete => &[],
    }
  }

  /// Whether the statement writes rows and therefore needs a `WITH CHECK`.
  #[inline]
  pub const fn needs_check(self) -> bool {
    !self.check_cmd_li().is_empty()
  }
}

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
  select_filtered(table, command, user, is_member, |_| true)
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
    policy.using_expr.is_some()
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
  select_filtered(table, command, user, is_member, |policy| {
    check_expr(policy).is_some()
  })
}

/// Splits the applicable policies into permissive and restrictive groups.
///
/// `keep` drops policies that cannot contribute to the requested predicate, so
/// every caller gets the same default-deny rule: no permissive policy means the
/// command sees no row.
fn select_filtered<'a>(
  table: &'a TableSnapshot,
  command: PolicyCommand,
  user: &str,
  is_member: impl Fn(&str, &str) -> bool,
  keep: impl Fn(&PolicyMeta) -> bool,
) -> PolicySelection<'a> {
  let mut selection = PolicySelection::default();
  for policy in table.enabled_policy_li() {
    if !policy_applies(policy, command, user, &is_member) || !keep(policy) {
      continue;
    }
    if policy.permissive {
      selection.permissive_li.push(policy);
    } else {
      selection.restrictive_li.push(policy);
    }
  }
  selection.state = if selection.permissive_li.is_empty() {
    PolicyState::DefaultDeny
  } else {
    PolicyState::Applied
  };
  selection
}

/// One statement's row-security facts.
#[derive(Debug, Clone, Copy)]
pub struct PolicyRequest<'a> {
  /// Table whose policies apply.
  pub table: &'a TableSnapshot,
  /// Statement command.
  pub operation: PolicyOp,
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
