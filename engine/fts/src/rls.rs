//! Row-level security policy composition and the `LEAKPROOF` pushdown barrier.
//!
//! PostgreSQL evaluates permissive policies with `OR`, restrictive policies
//! with `AND`, and then `AND`s the two groups. A command without any permissive
//! policy is default-deny. `UPDATE` and `INSERT ... ON CONFLICT DO UPDATE` also
//! require every affected sub-command's `WITH CHECK`, and a failed check raises
//! SQLSTATE `42501`.
//!
//! Non-`LEAKPROOF` predicates must never run before the policy predicates:
//! [`RlsExpr::split_pushdown`] keeps them above the security barrier, so a
//! division-by-zero in a user qualifier cannot observe a row the policy hides.
//! The Mode A `_scope_id` predicate is leakproof and stays below `BYPASSRLS`,
//! because bypassing row policies never crosses a tenant boundary.

use anydb_base::{RoleId, SQLSTATE_INSUFFICIENT_PRIVILEGE, ScopeId};
use ihash::HashMap;

use crate::error::{Error, Result};

/// Command a policy is declared for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PolicyCmd {
  /// Every command.
  All,
  /// `SELECT`.
  Select,
  /// `INSERT`.
  Insert,
  /// `UPDATE`.
  Update,
  /// `DELETE`.
  Delete,
}

impl PolicyCmd {
  /// Whether this policy command participates in `op`.
  #[inline]
  pub const fn applies_to(self, op: Cmd) -> bool {
    match op {
      Cmd::Select => matches!(self, Self::All | Self::Select),
      Cmd::Insert | Cmd::CopyFrom => matches!(self, Self::All | Self::Insert),
      Cmd::Update => matches!(self, Self::All | Self::Update),
      Cmd::Delete => matches!(self, Self::All | Self::Delete),
      Cmd::Merge => matches!(
        self,
        Self::All | Self::Select | Self::Insert | Self::Update | Self::Delete
      ),
      Cmd::InsertOnConflictUpdate => {
        matches!(self, Self::All | Self::Select | Self::Insert | Self::Update)
      }
    }
  }
}

/// SQL statement shape that drives which policy lists apply.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Cmd {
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
  /// `COPY ... FROM`, which has `INSERT` semantics.
  CopyFrom,
  /// `INSERT ... ON CONFLICT DO UPDATE`.
  InsertOnConflictUpdate,
}

impl Cmd {
  /// Whether rows are read through a `USING` expression.
  #[inline]
  pub const fn needs_using(self) -> bool {
    matches!(
      self,
      Self::Select | Self::Update | Self::Delete | Self::Merge | Self::InsertOnConflictUpdate
    )
  }

  /// Whether new rows are validated through `WITH CHECK`.
  #[inline]
  pub const fn needs_check(self) -> bool {
    matches!(
      self,
      Self::Insert | Self::Update | Self::Merge | Self::CopyFrom | Self::InsertOnConflictUpdate
    )
  }

  /// Actions whose `USING` predicate filters existing rows.
  #[inline]
  pub const fn using_cmd_li(self) -> &'static [PolicyCmd] {
    match self {
      Self::Select => &[PolicyCmd::Select],
      Self::Update => &[PolicyCmd::Update],
      Self::Delete => &[PolicyCmd::Delete],
      Self::Merge => &[PolicyCmd::Select, PolicyCmd::Update, PolicyCmd::Delete],
      Self::InsertOnConflictUpdate => &[PolicyCmd::Select, PolicyCmd::Update],
      Self::Insert | Self::CopyFrom => &[],
    }
  }

  /// Actions whose `WITH CHECK` predicate validates new rows.
  #[inline]
  pub const fn check_cmd_li(self) -> &'static [PolicyCmd] {
    match self {
      Self::Insert | Self::CopyFrom => &[PolicyCmd::Insert],
      Self::Update => &[PolicyCmd::Update],
      Self::Merge | Self::InsertOnConflictUpdate => &[PolicyCmd::Insert, PolicyCmd::Update],
      Self::Select | Self::Delete => &[],
    }
  }
}

/// One opaque predicate referenced by a policy expression.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RlsPred {
  /// Stable predicate name, unique inside one policy plan.
  pub name: Box<str>,
  /// Whether the expression is `LEAKPROOF`.
  pub leakproof: bool,
}

impl RlsPred {
  /// Builds one predicate.
  #[inline]
  pub fn new(name: impl Into<Box<str>>, leakproof: bool) -> Self {
    Self {
      name: name.into(),
      leakproof,
    }
  }
}

/// Policy expression tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RlsExpr {
  /// Always true.
  True,
  /// Always false.
  False,
  /// One caller-supplied predicate.
  Pred(RlsPred),
  /// Mode A `_scope_id = id`.
  Scope(ScopeId),
  /// Every operand must hold.
  And(Vec<Self>),
  /// At least one operand must hold.
  Or(Vec<Self>),
  /// Operand must not hold.
  Not(Box<Self>),
}

impl RlsExpr {
  /// Builds one predicate leaf.
  #[inline]
  pub fn pred(name: impl Into<Box<str>>, leakproof: bool) -> Self {
    Self::Pred(RlsPred::new(name, leakproof))
  }

  /// Combines operands with `AND`, removing `TRUE` and short-circuiting `FALSE`.
  pub fn and_li(mut item_li: Vec<Self>) -> Self {
    let mut out = Vec::with_capacity(item_li.len());
    for item in item_li.drain(..) {
      match item {
        Self::True => {}
        Self::False => return Self::False,
        Self::And(inner) => out.extend(inner),
        other => out.push(other),
      }
    }
    match out.len() {
      0 => Self::True,
      1 => out.pop().unwrap_or(Self::True),
      _ => Self::And(out),
    }
  }

  /// Combines operands with `OR`, removing `FALSE` and short-circuiting `TRUE`.
  pub fn or_li(mut item_li: Vec<Self>) -> Self {
    let mut out = Vec::with_capacity(item_li.len());
    for item in item_li.drain(..) {
      match item {
        Self::False => {}
        Self::True => return Self::True,
        Self::Or(inner) => out.extend(inner),
        other => out.push(other),
      }
    }
    match out.len() {
      0 => Self::False,
      1 => out.pop().unwrap_or(Self::False),
      _ => Self::Or(out),
    }
  }

  /// Marks every predicate leaf as `LEAKPROOF`.
  ///
  /// A catalog `LEAKPROOF` policy flag applies to the whole policy expression,
  /// even when its leaves were built as opaque predicates.
  pub fn into_leakproof(self) -> Self {
    match self {
      Self::Pred(pred) => Self::Pred(RlsPred {
        leakproof: true,
        ..pred
      }),
      Self::And(item_li) => Self::And(item_li.into_iter().map(Self::into_leakproof).collect()),
      Self::Or(item_li) => Self::Or(item_li.into_iter().map(Self::into_leakproof).collect()),
      Self::Not(inner) => Self::Not(Box::new(inner.into_leakproof())),
      other => other,
    }
  }

  /// Whether no non-`LEAKPROOF` predicate occurs in the expression.
  pub fn is_leakproof(&self) -> bool {
    match self {
      Self::True | Self::False | Self::Scope(_) => true,
      Self::Pred(pred) => pred.leakproof,
      Self::And(item_li) | Self::Or(item_li) => item_li.iter().all(Self::is_leakproof),
      Self::Not(inner) => inner.is_leakproof(),
    }
  }

  /// Whether the expression is constantly true.
  #[inline]
  pub const fn is_true(&self) -> bool {
    matches!(self, Self::True)
  }

  /// Whether the expression is constantly false.
  #[inline]
  pub const fn is_false(&self) -> bool {
    matches!(self, Self::False)
  }

  /// Whether `name` occurs as a predicate leaf anywhere in the expression.
  pub fn contains_pred(&self, name: &str) -> bool {
    match self {
      Self::Pred(pred) => pred.name.as_ref() == name,
      Self::And(item_li) | Self::Or(item_li) => item_li.iter().any(|item| item.contains_pred(name)),
      Self::Not(inner) => inner.contains_pred(name),
      Self::True | Self::False | Self::Scope(_) => false,
    }
  }

  /// Splits the expression into a leakproof pushdown part and a local part.
  ///
  /// An `AND` splits per operand, so its leakproof conjuncts still reach the
  /// storage layer. An `OR` is pushed as a whole only when every disjunct is
  /// leakproof; otherwise the complete `OR` stays above the barrier, because
  /// evaluating a non-leakproof disjunct first could leak a hidden row.
  pub fn split_pushdown(&self) -> (Self, Self) {
    match self {
      Self::And(item_li) => {
        let mut push_li = Vec::with_capacity(item_li.len());
        let mut local_li = Vec::with_capacity(item_li.len());
        for item in item_li {
          let (push, local) = item.split_pushdown();
          push_li.push(push);
          local_li.push(local);
        }
        (Self::and_li(push_li), Self::and_li(local_li))
      }
      _ if self.is_leakproof() => (self.clone(), Self::True),
      _ => (Self::True, self.clone()),
    }
  }

  /// Evaluates the expression against one partially evaluated row.
  pub fn eval(&self, row: &RlsRow) -> Result<bool> {
    match self {
      Self::True => Ok(true),
      Self::False => Ok(false),
      Self::Pred(pred) => row
        .pred_li
        .get(pred.name.as_ref())
        .copied()
        .ok_or_else(|| Error::MissingPredicate(pred.name.clone())),
      Self::Scope(scope) => Ok(row.scope_id == Some(*scope)),
      Self::And(item_li) => {
        for item in item_li {
          if !item.eval(row)? {
            return Ok(false);
          }
        }
        Ok(true)
      }
      Self::Or(item_li) => {
        for item in item_li {
          if item.eval(row)? {
            return Ok(true);
          }
        }
        Ok(false)
      }
      Self::Not(inner) => Ok(!inner.eval(row)?),
    }
  }
}

/// One `CREATE POLICY` row.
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
  /// Builds a permissive policy with no expressions (which act as `TRUE`).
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

  /// Whether the policy applies to `role`.
  #[inline]
  pub fn applies_to_role(&self, role: RoleId) -> bool {
    self.role_li.is_empty() || self.role_li.contains(&role)
  }

  /// `USING` expression when declared; policies without `USING` grant no read access.
  fn using_expr_scoped(&self) -> Option<RlsExpr> {
    let expr = self.using_expr.clone()?;
    Some(if self.is_leakproof {
      expr.into_leakproof()
    } else {
      expr
    })
  }

  /// `WITH CHECK` expression under [`Cmd::Update`] fallback semantics.
  fn check_of(&self, sub_cmd: PolicyCmd) -> RlsExpr {
    let expr = self
      .with_check_expr
      .clone()
      .or_else(|| {
        (self.cmd == PolicyCmd::All || sub_cmd == PolicyCmd::Update)
          .then(|| self.using_expr.clone())
          .flatten()
      })
      .unwrap_or(RlsExpr::True);
    if self.is_leakproof {
      expr.into_leakproof()
    } else {
      expr
    }
  }
}

/// View security context: `SECURITY INVOKER` runs as the caller, while
/// `SECURITY DEFINER` runs as the view owner.
///
/// A definer view carries the owner's privilege flags explicitly. Its
/// `bypass_rls`/`is_owner` decisions therefore never inherit the invoker's
/// flags, and an invoker with `BYPASSRLS` or table ownership cannot elevate a
/// definer function past its owner's policies.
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

/// Everything the planner needs to compile one statement.
#[derive(Debug, Clone)]
pub struct RlsRequest<'a> {
  /// Logical table being queried.
  pub table_id: u64,
  /// Session role.
  pub role_id: RoleId,
  /// `rolbypassrls`.
  pub bypass_rls: bool,
  /// Whether the session role owns the table.
  pub is_owner: bool,
  /// `ALTER TABLE ... FORCE ROW LEVEL SECURITY`.
  pub force_rls: bool,
  /// Whether RLS is enabled on the table.
  pub rls_enabled: bool,
  /// Mode A scope that always applies.
  pub mode_a_scope: Option<ScopeId>,
  /// Statement shape.
  pub cmd: Cmd,
  /// View security context.
  pub security: SecurityMode,
  /// Catalog version of the policy set.
  pub policy_version: u64,
  /// Policies of the table.
  pub policy_li: &'a [RlsPolicy],
}

impl<'a> RlsRequest<'a> {
  /// Builds a request with RLS enabled, `SECURITY INVOKER`, and no bypass.
  pub fn new(table_id: u64, role_id: RoleId, cmd: Cmd, policy_li: &'a [RlsPolicy]) -> Self {
    Self {
      table_id,
      role_id,
      bypass_rls: false,
      is_owner: false,
      force_rls: false,
      rls_enabled: true,
      mode_a_scope: None,
      cmd,
      security: SecurityMode::Invoker,
      policy_version: 0,
      policy_li,
    }
  }

  /// Sets `rolbypassrls`.
  #[inline]
  pub const fn with_bypass(mut self, bypass_rls: bool) -> Self {
    self.bypass_rls = bypass_rls;
    self
  }

  /// Sets table ownership.
  #[inline]
  pub const fn with_owner(mut self, is_owner: bool) -> Self {
    self.is_owner = is_owner;
    self
  }

  /// Sets `FORCE ROW LEVEL SECURITY`.
  #[inline]
  pub const fn with_force_rls(mut self, force_rls: bool) -> Self {
    self.force_rls = force_rls;
    self
  }

  /// Enables or disables RLS.
  #[inline]
  pub const fn with_rls_enabled(mut self, rls_enabled: bool) -> Self {
    self.rls_enabled = rls_enabled;
    self
  }

  /// Attaches a Mode A scope.
  #[inline]
  pub const fn with_scope(mut self, mode_a_scope: Option<ScopeId>) -> Self {
    self.mode_a_scope = mode_a_scope;
    self
  }

  /// Selects the view security context.
  #[inline]
  pub const fn with_security(mut self, security: SecurityMode) -> Self {
    self.security = security;
    self
  }

  /// Sets the catalog policy version.
  #[inline]
  pub const fn with_version(mut self, policy_version: u64) -> Self {
    self.policy_version = policy_version;
    self
  }
}

/// Prepared-plan cache key.
///
/// A cached plan is reusable only for the same effective role, the same
/// `BYPASSRLS` decision and the same catalog policy version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PlanCacheKey {
  /// Effective role after view security handling.
  pub role_id: RoleId,
  /// Whether row policies are bypassed.
  pub bypass_rls: bool,
  /// Catalog policy version.
  pub policy_version: u64,
  /// Mode A scope baked into the compiled predicates.
  pub mode_a_scope: Option<ScopeId>,
}

/// Security barrier placed between pushdown-safe and local policy predicates.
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
  /// A leakproof user qualifier may join the pushdown side; any other stays
  /// local, so it cannot observe a row the policy predicates still hide.
  pub fn plan_user(&self, user: RlsExpr) -> FilterPlan {
    let (user_push, user_local) = user.split_pushdown();
    let local = RlsExpr::and_li(vec![self.local.clone(), user_local]);
    FilterPlan {
      pushdown: RlsExpr::and_li(vec![self.pushdown.clone(), user_push]),
      barrier: !local.is_true(),
      local,
    }
  }
}

/// One split of user and policy predicates by pushdown eligibility.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FilterPlan {
  /// Predicates safe to evaluate in storage and indexes.
  pub pushdown: RlsExpr,
  /// Predicates that must run after the security barrier.
  pub local: RlsExpr,
  /// Whether the merged plan needs a barrier node.
  ///
  /// A fully leakproof policy can still combine with a non-leakproof user
  /// qualifier, so callers must consult this flag rather than the policy-only
  /// [`SecurityBarrier::barrier`].
  pub barrier: bool,
}

/// Compiled row-level security plan for one statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RlsPlan {
  /// Effective `USING` filter, including any Mode A scope.
  pub using: Option<RlsExpr>,
  /// Effective `WITH CHECK` filter, including any Mode A scope.
  pub check: Option<RlsExpr>,
  /// Per-action `USING` predicates, including the Mode A scope.
  pub branch_using_li: Vec<(PolicyCmd, RlsExpr)>,
  /// Per-action `WITH CHECK` predicates, including the Mode A scope.
  pub branch_check_li: Vec<(PolicyCmd, RlsExpr)>,
  /// Mode A scope predicate, kept even when `BYPASSRLS` skips policies.
  pub scope: Option<RlsExpr>,
  /// Pushdown split of [`Self::using`].
  pub barrier: SecurityBarrier,
  /// Prepared-plan cache key.
  pub cache_key: PlanCacheKey,
  /// Role whose policies were selected.
  pub effective_role: RoleId,
  /// Policies that participated in the plan.
  pub applied_policy_li: Vec<u64>,
  /// Whether row policies were bypassed by privilege or ownership.
  pub bypassed: bool,
  /// View security context.
  pub security: SecurityMode,
  /// Policy reported when a `WITH CHECK` fails.
  check_policy_id: u64,
}

impl RlsPlan {
  /// Evaluates the `USING` filter for one existing row.
  pub fn visible(&self, row: &RlsRow) -> Result<bool> {
    match &self.using {
      Some(expr) => expr.eval(row),
      None => Ok(true),
    }
  }

  /// Enforces the `WITH CHECK` filter for one new row.
  ///
  /// # Errors
  ///
  /// Returns SQLSTATE `42501` when a policy rejects the row, or when RLS is
  /// enabled but no permissive policy authorizes the command.
  pub fn enforce_check(&self, row: &RlsRow) -> Result<()> {
    let Some(expr) = &self.check else {
      return Ok(());
    };
    if expr.eval(row)? {
      return Ok(());
    }
    if expr.is_false() {
      return Err(Error::RlsDefaultDeny);
    }
    Err(Error::RlsViolation {
      policy_id: self.check_policy_id,
    })
  }

  /// Evaluates one action's `USING` predicate for an existing row.
  pub fn visible_branch(&self, branch: PolicyCmd, row: &RlsRow) -> Result<bool> {
    match self.branch_using_li.iter().find(|(cmd, _)| *cmd == branch) {
      Some((_, expr)) => expr.eval(row),
      None => Ok(true),
    }
  }

  /// Enforces one action's `WITH CHECK` predicate for a new row.
  ///
  /// `INSERT ... ON CONFLICT DO UPDATE` and `MERGE` take different checks on
  /// different branches; evaluating only the branch that actually runs avoids
  /// requiring predicates the executor never provided.
  pub fn enforce_branch(&self, branch: PolicyCmd, row: &RlsRow) -> Result<()> {
    let Some((_, expr)) = self.branch_check_li.iter().find(|(cmd, _)| *cmd == branch) else {
      return Ok(());
    };
    if expr.eval(row)? {
      return Ok(());
    }
    if expr.is_false() {
      return Err(Error::RlsDefaultDeny);
    }
    Err(Error::RlsViolation {
      policy_id: self.check_policy_id,
    })
  }

  /// Full statement boundary: enforce `WITH CHECK` whenever the command writes.
  pub fn enforce(&self, cmd: Cmd, row: &RlsRow) -> Result<()> {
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

/// Partially evaluated row: predicate values plus the Mode A scope.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RlsRow {
  /// Value of every predicate referenced by the plan.
  pub pred_li: HashMap<Box<str>, bool>,
  /// Scope id of the row, when the table is Mode A.
  pub scope_id: Option<ScopeId>,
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

  /// Records the Mode A scope of the row.
  #[inline]
  pub const fn with_scope(mut self, scope_id: Option<ScopeId>) -> Self {
    self.scope_id = scope_id;
    self
  }
}

/// Stateless compiler turning policy rows into one [`RlsPlan`].
pub struct RlsPlanner;

impl RlsPlanner {
  /// Compiles the plan of one statement.
  pub fn compile(req: &RlsRequest<'_>) -> Result<RlsPlan> {
    let effective_role = req.security.effective_role(req.role_id);
    // A definer view runs with the owner's privilege flags, never the caller's.
    let (bypass_rls, is_owner) = req
      .security
      .effective_privilege(req.bypass_rls, req.is_owner);
    let bypass = bypass_rls || (is_owner && !req.force_rls);
    let cache_key = PlanCacheKey {
      role_id: effective_role,
      bypass_rls: bypass,
      policy_version: req.policy_version,
      mode_a_scope: req.mode_a_scope,
    };
    let scope = req.mode_a_scope.map(RlsExpr::Scope);
    if bypass || !req.rls_enabled {
      let branch_using_li = req
        .cmd
        .using_cmd_li()
        .iter()
        .filter_map(|sub| scope_with(scope.clone(), None, true).map(|expr| (*sub, expr)))
        .collect::<Vec<_>>();
      let branch_check_li = req
        .cmd
        .check_cmd_li()
        .iter()
        .filter_map(|sub| scope_with(scope.clone(), None, true).map(|expr| (*sub, expr)))
        .collect::<Vec<_>>();
      // For `MERGE`, the overall target scan filter only applies `SELECT`
      // policies; `UPDATE` and `DELETE` `USING` branches stay separated in
      // `branch_using_li` so a row missing a `DELETE` policy never hides
      // `UPDATE` or `INSERT` branches.
      let using = if req.cmd == Cmd::Merge {
        branch_using_li
          .iter()
          .find(|(cmd, _)| *cmd == PolicyCmd::Select)
          .map(|(_, expr)| expr.clone())
      } else {
        combine_branch(&branch_using_li)
      };
      let check = combine_branch(&branch_check_li);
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
        check_policy_id: 0,
      });
    }
    let mut applied_policy_li = Vec::new();
    let mut branch_using_li = Vec::new();
    for sub_cmd in req.cmd.using_cmd_li() {
      let expr = Self::compile_using_for(req, *sub_cmd, effective_role, &mut applied_policy_li);
      if let Some(combined) = scope_with(scope.clone(), Some(expr), true) {
        branch_using_li.push((*sub_cmd, combined));
      }
    }
    let mut branch_check_li = Vec::new();
    let mut check_policy_id = None;
    for sub_cmd in req.cmd.check_cmd_li() {
      let (expr, contributed) =
        Self::compile_check_for(req, *sub_cmd, effective_role, &mut applied_policy_li);
      if check_policy_id.is_none() {
        check_policy_id = contributed;
      }
      if let Some(combined) = scope_with(scope.clone(), Some(expr), true) {
        branch_check_li.push((*sub_cmd, combined));
      }
    }
    // For `MERGE`, the overall target scan filter only applies `SELECT`
    // policies; `UPDATE` and `DELETE` `USING` branches stay separated in
    // `branch_using_li` so a row missing a `DELETE` policy never hides
    // `UPDATE` or `INSERT` branches.
    let using = if req.cmd == Cmd::Merge {
      branch_using_li
        .iter()
        .find(|(cmd, _)| *cmd == PolicyCmd::Select)
        .map(|(_, expr)| expr.clone())
    } else {
      combine_branch(&branch_using_li)
    };
    let check = combine_branch(&branch_check_li);
    let barrier = SecurityBarrier::new(using.as_ref().unwrap_or(&RlsExpr::True));
    let check_policy_id = check_policy_id.unwrap_or(0);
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
      check_policy_id,
    })
  }

  /// Compiles the `USING` list of one policy command.
  fn compile_using_for(
    req: &RlsRequest<'_>,
    sub_cmd: PolicyCmd,
    role: RoleId,
    applied: &mut Vec<u64>,
  ) -> RlsExpr {
    let mut permissive_li = Vec::new();
    let mut restrictive_li = Vec::new();
    for policy in req.policy_li {
      if policy.table_id != req.table_id
        || !policy.applies_to_role(role)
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
  /// Returns the expression and the first policy that actually contributed a
  /// `WITH CHECK` predicate, so a violation names a check policy rather than a
  /// `SELECT`-only or `USING`-only row that merely appears first.
  fn compile_check_for(
    req: &RlsRequest<'_>,
    sub_cmd: PolicyCmd,
    role: RoleId,
    applied: &mut Vec<u64>,
  ) -> (RlsExpr, Option<u64>) {
    let mut permissive_li = Vec::new();
    let mut restrictive_li = Vec::new();
    let mut check_policy_id = None;
    for policy in req.policy_li {
      if policy.table_id != req.table_id
        || !policy.applies_to_role(role)
        || !Self::matches_cmd(policy.cmd, sub_cmd)
      {
        continue;
      }
      applied.push(policy.id);
      let contributed = policy.with_check_expr.is_some()
        || ((policy.cmd == PolicyCmd::All || sub_cmd == PolicyCmd::Update)
          && policy.using_expr.is_some());
      if contributed && check_policy_id.is_none() {
        check_policy_id = Some(policy.id);
      }
      let expr = policy.check_of(sub_cmd);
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
    (
      RlsExpr::and_li(vec![permissive, RlsExpr::and_li(restrictive_li)]),
      check_policy_id,
    )
  }

  /// Whether a policy declared for `declared` participates in `sub_cmd`.
  #[inline]
  fn matches_cmd(declared: PolicyCmd, sub_cmd: PolicyCmd) -> bool {
    declared == PolicyCmd::All || declared == sub_cmd
  }
}

/// Combines per-action predicates into the single conservative filter.
fn combine_branch(branch_li: &[(PolicyCmd, RlsExpr)]) -> Option<RlsExpr> {
  if branch_li.is_empty() {
    return None;
  }
  Some(RlsExpr::and_li(
    branch_li.iter().map(|(_, expr)| expr.clone()).collect(),
  ))
}

/// Adds the scope conjunct to a policy predicate when the command reads.
fn scope_with(scope: Option<RlsExpr>, policy: Option<RlsExpr>, needed: bool) -> Option<RlsExpr> {
  if !needed {
    return None;
  }
  match (scope, policy) {
    (None, None) => None,
    (Some(scope), None) => Some(scope),
    (None, Some(policy)) => Some(policy),
    (Some(scope), Some(policy)) => Some(RlsExpr::and_li(vec![scope, policy])),
  }
}
