//! Multi-tenant statement, transaction and session timeouts.
//!
//! Timeouts form four nested layers: a tenant policy, a database policy, a
//! PG role policy and the session GUCs. Each policy layer imposes a hard
//! ceiling, the effective value is the smallest non-zero one, and there is no
//! process-wide runtime cap: a tenant whose ceiling is zero is genuinely
//! unlimited. A session can therefore never disable a deadline that a tenant
//! administrator configured by passing `0` or `u64::MAX`.
//!
//! Deadlines use [`Instant`], never the coarse wall clock, because elapsed
//! monotonic time is what a timeout measures.

use core::{fmt, result::Result, time::Duration};
use std::time::Instant;

use crate::{
  error::Error,
  sqlstate::{
    SQLSTATE_IDLE_IN_TXN_TIMEOUT, SQLSTATE_IDLE_SESSION_TIMEOUT, SQLSTATE_LOCK_NOT_AVAILABLE,
    SQLSTATE_QUERY_CANCELED, SQLSTATE_TRANSACTION_TIMEOUT,
  },
  wire::{WireReader, WireWriter},
};

/// Which deadline fired.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum TimeoutKind {
  /// `statement_timeout`: cancel the running statement.
  Statement,
  /// `transaction_timeout`: terminate the connection when the transaction as
  /// a whole outlives its budget.
  Transaction,
  /// `idle_in_transaction_session_timeout`: terminate an abandoned transaction.
  IdleInTransaction,
  /// `lock_timeout`: cancel a statement waiting for a lock.
  Lock,
  /// `idle_session_timeout`: terminate an idle connection.
  IdleSession,
}

impl TimeoutKind {
  /// ISO SQLSTATE reported for this kind.
  #[inline]
  pub const fn sqlstate(self) -> &'static str {
    match self {
      Self::Statement => SQLSTATE_QUERY_CANCELED,
      Self::Transaction => SQLSTATE_TRANSACTION_TIMEOUT,
      Self::IdleInTransaction => SQLSTATE_IDLE_IN_TXN_TIMEOUT,
      Self::Lock => SQLSTATE_LOCK_NOT_AVAILABLE,
      Self::IdleSession => SQLSTATE_IDLE_SESSION_TIMEOUT,
    }
  }

  /// Whether the timeout ends the connection instead of only the statement.
  ///
  /// PostgreSQL marks the three connection-level timeouts as `FATAL`; the
  /// statement and lock timeouts are `ERROR` and leave the session usable.
  #[inline]
  pub const fn is_fatal(self) -> bool {
    matches!(
      self,
      Self::Transaction | Self::IdleInTransaction | Self::IdleSession
    )
  }

  /// Exact wire error message for this timeout.
  #[inline]
  pub const fn message(self) -> &'static str {
    match self {
      Self::Statement => "canceling statement due to statement timeout",
      Self::Transaction => "terminating connection due to transaction timeout",
      Self::IdleInTransaction => "terminating connection due to idle-in-transaction timeout",
      Self::Lock => "canceling statement due to lock timeout",
      Self::IdleSession => "terminating connection due to idle-session timeout",
    }
  }
}

impl fmt::Display for TimeoutKind {
  #[inline]
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.message())
  }
}

/// Hard upper bounds imposed by one policy layer, in milliseconds.
///
/// A zero field means "this layer imposes no cap". A non-zero field is an
/// absolute ceiling that no session value can exceed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TimeoutCeiling {
  /// Cap for `statement_timeout`.
  pub statement_ms: u64,
  /// Cap for `transaction_timeout`.
  pub transaction_ms: u64,
  /// Cap for `idle_in_transaction_session_timeout`.
  pub idle_in_txn_ms: u64,
  /// Cap for `lock_timeout`.
  pub lock_ms: u64,
  /// Cap for `idle_session_timeout`.
  pub idle_session_ms: u64,
  /// Upper bound for lock leases held by the storage layer.
  ///
  /// Unlike the five timeouts above this is a server-side knob, so a session
  /// cannot raise or lower it.
  pub lock_ttl_cap_ms: u64,
}

impl TimeoutCeiling {
  /// Encodes the six millisecond limits in declaration order.
  pub fn encode(&self, wire: &mut WireWriter) {
    wire.u64(self.statement_ms);
    wire.u64(self.transaction_ms);
    wire.u64(self.idle_in_txn_ms);
    wire.u64(self.lock_ms);
    wire.u64(self.idle_session_ms);
    wire.u64(self.lock_ttl_cap_ms);
  }

  /// Decodes the six millisecond limits in declaration order.
  pub fn decode(wire: &mut WireReader<'_>) -> Result<Self, Error> {
    Ok(Self {
      statement_ms: wire.u64()?,
      transaction_ms: wire.u64()?,
      idle_in_txn_ms: wire.u64()?,
      lock_ms: wire.u64()?,
      idle_session_ms: wire.u64()?,
      lock_ttl_cap_ms: wire.u64()?,
    })
  }

  /// Ceilings suitable for isolating many tenants on one cluster.
  ///
  /// A runaway statement is cancelled after 30 s, a transaction is terminated
  /// after five minutes, an abandoned transaction or an idle connection is
  /// dropped after a minute or thirty minutes respectively, and lock waits are
  /// capped at five seconds so one tenant cannot stall another.
  #[inline]
  pub const fn strict_multi_tenant() -> Self {
    Self {
      statement_ms: 30_000,
      transaction_ms: 300_000,
      idle_in_txn_ms: 60_000,
      lock_ms: 5_000,
      idle_session_ms: 1_800_000,
      lock_ttl_cap_ms: 60_000,
    }
  }

  /// Ceiling of one session-settable timeout.
  #[inline]
  pub const fn limit(self, kind: TimeoutKind) -> u64 {
    match kind {
      TimeoutKind::Statement => self.statement_ms,
      TimeoutKind::Transaction => self.transaction_ms,
      TimeoutKind::IdleInTransaction => self.idle_in_txn_ms,
      TimeoutKind::Lock => self.lock_ms,
      TimeoutKind::IdleSession => self.idle_session_ms,
    }
  }

  /// Checks that this child ceiling never exceeds `parent`.
  ///
  /// A zero parent field means the parent imposes no bound, so any child value
  /// is accepted. The first offending field is reported as its
  /// [`TimeoutKind`]. `lock_ttl_cap_ms` is a storage knob rather than a
  /// session timeout, so it is not part of this validation.
  pub fn validate_child(self, parent: Self) -> Result<(), TimeoutKind> {
    for (kind, own, limit) in [
      (
        TimeoutKind::Statement,
        self.statement_ms,
        parent.statement_ms,
      ),
      (
        TimeoutKind::Transaction,
        self.transaction_ms,
        parent.transaction_ms,
      ),
      (
        TimeoutKind::IdleInTransaction,
        self.idle_in_txn_ms,
        parent.idle_in_txn_ms,
      ),
      (TimeoutKind::Lock, self.lock_ms, parent.lock_ms),
      (
        TimeoutKind::IdleSession,
        self.idle_session_ms,
        parent.idle_session_ms,
      ),
    ] {
      if limit > 0 && own > limit {
        return Err(kind);
      }
    }
    Ok(())
  }

  /// Validates an explicit `SET <kind> = requested_ms` below a parent bound.
  ///
  /// When the parent configures a non-zero bound, both a value above it and an
  /// explicit zero are rejected: zero would read as "disable the cap" instead
  /// of "inherit". The child must use `RESET` to inherit the parent's zero.
  pub fn validate_explicit_set(
    kind: TimeoutKind,
    requested_ms: u64,
    parent_limit_ms: u64,
  ) -> Result<(), TimeoutKind> {
    if parent_limit_ms == 0 {
      return Ok(());
    }
    if requested_ms == 0 || requested_ms > parent_limit_ms {
      return Err(kind);
    }
    Ok(())
  }
}

/// Timeouts requested by a session, in milliseconds.
///
/// Zero means the session did not request a timeout; it never means "ignore
/// the ceiling". The session can only tighten, never relax, a policy bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TimeoutCfg {
  /// Requested `statement_timeout`.
  pub statement_ms: u64,
  /// Requested `transaction_timeout`.
  pub transaction_ms: u64,
  /// Requested `idle_in_transaction_session_timeout`.
  pub idle_in_txn_ms: u64,
  /// Requested `lock_timeout`.
  pub lock_ms: u64,
  /// Requested `idle_session_timeout`.
  pub idle_session_ms: u64,
}

/// The timeouts that actually apply after every policy layer is considered.
///
/// Zero means "no deadline" only when no layer configured a cap.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct EffectiveTimeout {
  /// Effective `statement_timeout`.
  pub statement_ms: u64,
  /// Effective `transaction_timeout`.
  pub transaction_ms: u64,
  /// Effective `idle_in_transaction_session_timeout`.
  pub idle_in_txn_ms: u64,
  /// Effective `lock_timeout`.
  pub lock_ms: u64,
  /// Effective `idle_session_timeout`.
  pub idle_session_ms: u64,
  /// Effective lock lease cap; no session value participates in it.
  pub lock_ttl_cap_ms: u64,
}

/// Smallest non-zero value among three layers.
///
/// Ignoring zeros implements "zero means this layer imposes no bound" so a
/// session cannot bypass a configured ceiling with `0` or `u64::MAX`.
#[inline]
const fn min_nonzero_3(first: u64, second: u64, third: u64) -> u64 {
  smaller_nonzero(smaller_nonzero(first, second), third)
}

/// Smallest non-zero value among four layers.
#[inline]
const fn min_nonzero_4(first: u64, second: u64, third: u64, fourth: u64) -> u64 {
  smaller_nonzero(min_nonzero_3(first, second, third), fourth)
}

/// Resolves the effective connection cap across the three policy layers.
///
/// A zero tenant or database cap means "unlimited", and a negative role cap
/// means "inherit". An explicit role cap of zero forbids every connection, as
/// PostgreSQL `ALTER ROLE ... CONNECTION LIMIT 0` requires, so it wins over the
/// other layers. Returns `None` when no layer caps connections. The session
/// layer cannot alter this value.
#[inline]
pub const fn resolve_conn_limit(tenant: u32, database: u32, role: i32) -> Option<u32> {
  if role == 0 {
    return Some(0);
  }
  let role_cap = if role > 0 { role as u32 } else { 0 };
  // Every input is a `u32`, so widening and narrowing the shared `u64` helper
  // is exact.
  match min_nonzero_3(tenant as u64, database as u64, role_cap as u64) as u32 {
    0 => None,
    cap => Some(cap),
  }
}

/// Smaller of two values, treating zero as "no request".
#[inline]
const fn smaller_nonzero(left: u64, right: u64) -> u64 {
  if left == 0 {
    right
  } else if right == 0 || left < right {
    left
  } else {
    right
  }
}

impl EffectiveTimeout {
  /// Resolves the session request against the tenant, database and role
  /// ceilings.
  ///
  /// Each timeout becomes the smallest non-zero value among the four layers.
  /// A non-zero tenant ceiling therefore survives any `0` or `u64::MAX` in the
  /// database, role or session layer. `lock_ttl_cap_ms` is a storage knob, so
  /// only the three policy layers participate in it.
  #[inline]
  pub const fn resolve(
    session: TimeoutCfg,
    tenant: TimeoutCeiling,
    database: TimeoutCeiling,
    role: TimeoutCeiling,
  ) -> Self {
    Self {
      statement_ms: min_nonzero_4(
        session.statement_ms,
        tenant.statement_ms,
        database.statement_ms,
        role.statement_ms,
      ),
      transaction_ms: min_nonzero_4(
        session.transaction_ms,
        tenant.transaction_ms,
        database.transaction_ms,
        role.transaction_ms,
      ),
      idle_in_txn_ms: min_nonzero_4(
        session.idle_in_txn_ms,
        tenant.idle_in_txn_ms,
        database.idle_in_txn_ms,
        role.idle_in_txn_ms,
      ),
      lock_ms: min_nonzero_4(
        session.lock_ms,
        tenant.lock_ms,
        database.lock_ms,
        role.lock_ms,
      ),
      idle_session_ms: min_nonzero_4(
        session.idle_session_ms,
        tenant.idle_session_ms,
        database.idle_session_ms,
        role.idle_session_ms,
      ),
      lock_ttl_cap_ms: min_nonzero_3(
        tenant.lock_ttl_cap_ms,
        database.lock_ttl_cap_ms,
        role.lock_ttl_cap_ms,
      ),
    }
  }
}

/// Absolute deadlines for one running statement.
///
/// The transaction deadline spans the whole transaction; the statement and
/// lock deadlines are recomputed for every statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeoutBudget {
  /// Deadline of the running statement.
  pub stmt_deadline: Option<Instant>,
  /// Deadline of the enclosing transaction.
  pub txn_deadline: Option<Instant>,
  /// Deadline of the current lock wait.
  pub lock_deadline: Option<Instant>,
}

impl TimeoutBudget {
  /// Rejects the budget when the earliest deadline has already fired.
  ///
  /// The check is monotonic and non-consuming, so a retry loop can call it
  /// before every attempt without resetting any deadline.
  #[inline]
  pub fn check(self, now: Instant) -> Result<(), Error> {
    match self.expired_kind(now) {
      Some(kind) => Err(Error::Timeout(kind)),
      None => Ok(()),
    }
  }

  /// Builds a budget from the three optional deadlines.
  #[inline]
  pub const fn new(
    stmt_deadline: Option<Instant>,
    txn_deadline: Option<Instant>,
    lock_deadline: Option<Instant>,
  ) -> Self {
    Self {
      stmt_deadline,
      txn_deadline,
      lock_deadline,
    }
  }

  /// An empty budget without any deadline.
  #[inline]
  pub const fn empty() -> Self {
    Self::new(None, None, None)
  }

  /// Replaces the lock deadline, typically when a lock wait starts or ends.
  #[inline]
  pub const fn with_lock_deadline(mut self, lock_deadline: Option<Instant>) -> Self {
    self.lock_deadline = lock_deadline;
    self
  }

  /// Earliest configured deadline and the timeout kind it reports.
  ///
  /// Ties keep the highest-priority kind: a transaction deadline is `FATAL` and
  /// wins over both, then a lock deadline wins over a statement deadline. The
  /// resolved kind lets a waiter report the exact timeout without re-reading a
  /// clock that may lag the timer that just fired.
  #[inline]
  pub fn earliest_deadline_kind(self) -> Option<(Instant, TimeoutKind)> {
    let mut earliest: Option<(Instant, TimeoutKind)> = None;
    for (deadline, kind) in [
      (self.txn_deadline, TimeoutKind::Transaction),
      (self.lock_deadline, TimeoutKind::Lock),
      (self.stmt_deadline, TimeoutKind::Statement),
    ] {
      let Some(deadline) = deadline else {
        continue;
      };
      match earliest {
        Some((current, _)) if current <= deadline => {}
        _ => earliest = Some((deadline, kind)),
      }
    }
    earliest
  }

  /// Earliest of all configured deadlines.
  #[inline]
  pub fn effective_deadline(self) -> Option<Instant> {
    self.earliest_deadline_kind().map(|(deadline, _)| deadline)
  }

  /// Whole milliseconds until the earliest deadline, floored at zero.
  ///
  /// Returns `None` when no deadline is configured.
  #[inline]
  pub fn remaining_ms(self, now: Instant) -> Option<u64> {
    self.effective_deadline().map(|deadline| {
      u64::try_from(deadline.saturating_duration_since(now).as_millis()).unwrap_or(u64::MAX)
    })
  }

  /// Time until the earliest deadline, or zero once it has passed.
  ///
  /// Returns `None` when no deadline is configured.
  #[inline]
  pub fn remaining_dur(self, now: Instant) -> Option<Duration> {
    self
      .effective_deadline()
      .map(|deadline| deadline.saturating_duration_since(now))
  }

  /// Reports which timeout fired, falling back to `default` when none is set.
  ///
  /// A runtime timer may fire from a clock that runs ahead of `now`, so the
  /// caller's reading is consulted first; when it has not caught up yet the
  /// earliest configured deadline still identifies the exact kind. This keeps
  /// tests on their virtual clock instead of reaching around it.
  #[inline]
  pub fn expired_kind_or_default(self, now: Instant, default: TimeoutKind) -> TimeoutKind {
    self
      .expired_kind(now)
      .or_else(|| {
        self
          .effective_deadline()
          .and_then(|deadline| self.expired_kind(deadline))
      })
      .unwrap_or(default)
  }

  /// Reports which timeout fired, if any.
  ///
  /// The earliest expired deadline wins. On an exact tie the lock timeout is
  /// reported first, mirroring `postgres.c`, and an expired transaction
  /// deadline takes precedence over both because it is `FATAL`.
  #[inline]
  pub fn expired_kind(self, now: Instant) -> Option<TimeoutKind> {
    if self.txn_deadline.is_some_and(|deadline| deadline <= now) {
      return Some(TimeoutKind::Transaction);
    }
    let stmt = self.stmt_deadline.filter(|deadline| *deadline <= now);
    let lock = self.lock_deadline.filter(|deadline| *deadline <= now);
    match (stmt, lock) {
      (Some(stmt), Some(lock)) => Some(if lock <= stmt {
        TimeoutKind::Lock
      } else {
        TimeoutKind::Statement
      }),
      (Some(_), None) => Some(TimeoutKind::Statement),
      (None, Some(_)) => Some(TimeoutKind::Lock),
      (None, None) => None,
    }
  }
}
