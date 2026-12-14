//! Row-security policy selection, compilation and the `LEAKPROOF` barrier.
//!
//! The module owns both layers used by the SQL front ends:
//!
//! - [`select`] selects catalog [`PolicyMeta`](crate::catalog::PolicyMeta) rows
//!   against a statement command and a caller identity;
//! - the typed [`RlsPolicy`] compiler turns the same catalog facts into a
//!   [`RlsPlan`] whose leaf predicates the executor evaluates.
//!
//! PostgreSQL evaluates permissive policies with `OR`, restrictive policies
//! with `AND`, and then `AND`s the two groups. A command without any
//! contributing permissive policy is default-deny. `UPDATE` and
//! `INSERT ... ON CONFLICT DO UPDATE` also require every affected sub-command's
//! `WITH CHECK`, and a failed check raises SQLSTATE `42501`.
//!
//! Non-`LEAKPROOF` predicates must never run before the policy predicates:
//! [`RlsExpr::split_pushdown`] keeps them above the security barrier, so a
//! division-by-zero in a user qualifier cannot observe a row the policy hides.
//! The Mode A `_scope_id` predicate is leakproof and stays below `BYPASSRLS`,
//! because bypassing row policies never crosses a tenant boundary.

use core::result::Result as CoreResult;

use anydb_base::SQLSTATE_INSUFFICIENT_PRIVILEGE;

mod barrier;
mod expr;
mod plan;
mod planner;
mod policy;
mod request;
mod select;

pub use barrier::{CheckBranch, FilterPlan, SecurityBarrier};
pub use expr::RlsExpr;
pub use plan::{RlsPlan, RlsRow};
pub use planner::RlsPlanner;
pub use policy::{RlsPolicy, RlsSecurity};
pub use request::{PlanCacheKey, RlsRequest};
pub use select::{
  PolicyRequest, PolicySelection, PolicySet, PolicyState, SecurityMode, evaluate_policy,
  policy_applies, select_check_policy, select_policy, select_using_policy,
};

/// Result of one row-security compilation or evaluation.
pub type RlsResult<T> = CoreResult<T, RlsError>;

/// Failure raised while compiling or enforcing a row-security policy.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RlsError {
  /// A policy rejected the new row during `WITH CHECK`.
  #[error("row-level security policy {policy_id} rejected the row")]
  PolicyViolation {
    /// Identifier of the policy that failed its check expression.
    policy_id: u64,
  },

  /// No permissive policy authorizes the command.
  #[error("row-level security denies every row for this command")]
  DefaultDeny,

  /// The Mode A `_scope_id` predicate rejected the row.
  #[error("row-level security scope check rejected the row")]
  ScopeViolation,

  /// A policy expression refers to a predicate the caller did not evaluate.
  #[error("row-level security predicate {0:?} has no value")]
  MissingPredicate(Box<str>),
}

impl RlsError {
  /// PostgreSQL SQLSTATE exposed by the server layer.
  #[inline]
  pub const fn sqlstate(&self) -> &'static str {
    SQLSTATE_INSUFFICIENT_PRIVILEGE
  }
}

/// Policy command stored in one catalog policy row.
///
/// The command vocabulary lives once in the shared IR; the planner, the
/// catalog snapshot and the codec all address the same enum.
pub use anydb_sql_ir::PolicyCommand as PolicyCmd;

/// Whether the policy command `cmd` participates in statement shape `op`.
#[inline]
pub const fn cmd_applies(cmd: PolicyCmd, op: Cmd) -> bool {
  match op {
    Cmd::Select => matches!(cmd, PolicyCmd::All | PolicyCmd::Select),
    Cmd::Insert | Cmd::CopyFrom => matches!(cmd, PolicyCmd::All | PolicyCmd::Insert),
    Cmd::Update => matches!(cmd, PolicyCmd::All | PolicyCmd::Update),
    Cmd::Delete => matches!(cmd, PolicyCmd::All | PolicyCmd::Delete),
    Cmd::Merge => matches!(
      cmd,
      PolicyCmd::All
        | PolicyCmd::Select
        | PolicyCmd::Insert
        | PolicyCmd::Update
        | PolicyCmd::Delete
    ),
    Cmd::InsertOnConflictUpdate => matches!(
      cmd,
      PolicyCmd::All | PolicyCmd::Select | PolicyCmd::Insert | PolicyCmd::Update
    ),
  }
}

/// Statement shape used to select policies.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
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
  /// Whether new rows are validated through `WITH CHECK`.
  #[inline]
  pub const fn needs_check(self) -> bool {
    matches!(
      self,
      Self::Insert | Self::Update | Self::Merge | Self::CopyFrom | Self::InsertOnConflictUpdate
    )
  }

  /// Actions whose `USING` predicate filters existing rows.
  ///
  /// An `UPDATE`, `DELETE` or `ON CONFLICT` that reads table columns also runs
  /// the matching `FOR SELECT` policies, exactly as PostgreSQL 19 does.
  #[inline]
  pub const fn using_cmd_li(self, reads_column: bool) -> &'static [PolicyCmd] {
    match self {
      Self::Select => &[PolicyCmd::Select],
      Self::Update => {
        if reads_column {
          &[PolicyCmd::Select, PolicyCmd::Update]
        } else {
          &[PolicyCmd::Update]
        }
      }
      Self::Delete => {
        if reads_column {
          &[PolicyCmd::Select, PolicyCmd::Delete]
        } else {
          &[PolicyCmd::Delete]
        }
      }
      Self::Merge => &[PolicyCmd::Select, PolicyCmd::Update, PolicyCmd::Delete],
      Self::InsertOnConflictUpdate => {
        if reads_column {
          &[PolicyCmd::Select, PolicyCmd::Update]
        } else {
          &[PolicyCmd::Update]
        }
      }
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

/// One named predicate leaf referenced by a policy expression.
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
