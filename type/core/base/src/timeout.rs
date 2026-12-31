//! Multi-org statement, transaction and session timeouts.
//!
//! Timeouts form four nested layers: an org policy, a database policy, a
//! PG role policy and the session GUCs. Each policy layer imposes a hard
//! ceiling, the effective value is the smallest non-zero one, and there is no
//! process-wide runtime cap: an org whose ceiling is zero is genuinely
//! unlimited. A session can therefore never disable a deadline that an org
//! administrator configured by passing `0` or `u64::MAX`.
//!
//! Deadlines use [`Instant`], never the coarse wall clock, because elapsed
//! monotonic time is what a timeout measures.

use core::{fmt, result::Result, time::Duration};
use std::time::Instant;

use anydb_spi_type::DeadlineMs;
use hio_ctrl::{BackoffErr, DeadlineCheck, min_nonzero_3, min_nonzero_4};
use hio_exec::try_now_ms;

use crate::{
  error::Error,
  sqlstate::{
    SQLSTATE_IDLE_IN_TXN_TIMEOUT, SQLSTATE_IDLE_SESSION_TIMEOUT, SQLSTATE_LOCK_NOT_AVAILABLE,
    SQLSTATE_QUERY_CANCELED, SQLSTATE_TRANSACTION_TIMEOUT,
  },
  wire::{WireReader, WireWriter},
};

/// Current monotonic instant projected from the active `hio_exec` nanosecond clock.
///
/// Delegates to the executor's single monotonic anchor so timeout budgets and
/// cache sink clocks read the same timeline domain and base.
#[inline]
pub fn now_instant() -> Instant {
  hio_exec::now_instant()
}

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

  /// Ceilings suitable for isolating many orgs on one cluster.
  ///
  /// A runaway statement is cancelled after 30 s, a transaction is terminated
  /// after five minutes, an abandoned transaction or an idle connection is
  /// dropped after a minute or thirty minutes respectively, and lock waits are
  /// capped at five seconds so one org cannot stall another.
  #[inline]
  pub const fn strict_multi_org() -> Self {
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

/// Resolves the effective connection cap across the three policy layers.
///
/// A zero org or database cap means "unlimited", and a negative role cap
/// means "inherit". An explicit role cap of zero forbids every connection, as
/// PostgreSQL `ALTER ROLE ... CONNECTION LIMIT 0` requires, so it wins over the
/// other layers. Returns `None` when no layer caps connections. The session
/// layer cannot alter this value.
#[inline]
pub const fn resolve_conn_limit(org: u32, database: u32, role: i32) -> Option<u32> {
  if role == 0 {
    return Some(0);
  }
  let role_cap = if role > 0 { role as u32 } else { 0 };
  // Every input is a `u32`, so widening and narrowing the shared `u64` helper
  // is exact.
  match min_nonzero_3(org as u64, database as u64, role_cap as u64) as u32 {
    0 => None,
    cap => Some(cap),
  }
}

impl EffectiveTimeout {
  /// Resolves the session request against the org, database and role
  /// ceilings.
  ///
  /// Each timeout becomes the smallest non-zero value among the four layers.
  /// A non-zero org ceiling therefore survives any `0` or `u64::MAX` in the
  /// database, role or session layer. `lock_ttl_cap_ms` is a storage knob, so
  /// only the three policy layers participate in it.
  #[inline]
  pub const fn resolve(
    session: TimeoutCfg,
    org: TimeoutCeiling,
    database: TimeoutCeiling,
    role: TimeoutCeiling,
  ) -> Self {
    Self {
      statement_ms: min_nonzero_4(
        session.statement_ms,
        org.statement_ms,
        database.statement_ms,
        role.statement_ms,
      ),
      transaction_ms: min_nonzero_4(
        session.transaction_ms,
        org.transaction_ms,
        database.transaction_ms,
        role.transaction_ms,
      ),
      idle_in_txn_ms: min_nonzero_4(
        session.idle_in_txn_ms,
        org.idle_in_txn_ms,
        database.idle_in_txn_ms,
        role.idle_in_txn_ms,
      ),
      lock_ms: min_nonzero_4(session.lock_ms, org.lock_ms, database.lock_ms, role.lock_ms),
      idle_session_ms: min_nonzero_4(
        session.idle_session_ms,
        org.idle_session_ms,
        database.idle_session_ms,
        role.idle_session_ms,
      ),
      lock_ttl_cap_ms: min_nonzero_3(
        org.lock_ttl_cap_ms,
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

  /// Earliest of all configured deadlines converted to a logical millisecond deadline.
  #[inline]
  pub fn effective_deadline_ms(self, now: Instant) -> Result<Option<DeadlineMs>, Error> {
    self.check(now)?;
    let Some(deadline) = self.effective_deadline() else {
      return Ok(None);
    };
    let rem = deadline.saturating_duration_since(now);
    let base_ms =
      try_now_ms().map_err(|_| Error::Internal("hio runtime monotonic clock unavailable"))?;
    let delta_ms = u64::try_from(rem.as_nanos().saturating_add(999_999) / 1_000_000)
      .unwrap_or(u64::MAX)
      .max(1);
    Ok(Some(DeadlineMs::new(base_ms.saturating_add(delta_ms))))
  }

  /// Checks `self` against the active executor clock and returns the earliest
  /// effective logical deadline.
  #[inline]
  pub fn effective_deadline_checked(self) -> Result<Option<DeadlineMs>, Error> {
    self.effective_deadline_ms_now()
  }

  /// Earliest deadline as logical milliseconds on the active executor clock.
  #[inline]
  pub fn effective_deadline_ms_now(self) -> Result<Option<DeadlineMs>, Error> {
    self.effective_deadline_ms(now_instant())
  }

  /// Fails immediately if any configured deadline has passed on the active
  /// executor clock.
  #[inline]
  pub fn check_now(self) -> Result<(), Error> {
    self.check(now_instant())
  }

  /// Whole milliseconds until the earliest deadline, floored at zero.
  ///
  /// Returns `None` when no deadline is configured.
  #[inline]
  pub fn remaining_ms(self, now: Instant) -> Option<u64> {
    DeadlineCheck::new(self.effective_deadline()).remaining_ms(now)
  }

  /// Whole milliseconds until the earliest deadline on the active executor
  /// clock, floored at zero.
  #[inline]
  pub fn remaining_ms_now(self) -> Option<u64> {
    self.remaining_ms(now_instant())
  }

  /// Time until the earliest deadline, or zero once it has passed.
  ///
  /// Returns `None` when no deadline is configured.
  #[inline]
  pub fn remaining_dur(self, now: Instant) -> Option<Duration> {
    DeadlineCheck::new(self.effective_deadline()).remaining(now)
  }

  /// Time until the earliest deadline on the active executor clock, or zero
  /// once it has passed.
  #[inline]
  pub fn remaining_dur_now(self) -> Option<Duration> {
    self.remaining_dur(now_instant())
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

  /// Reports which timeout fired on the active executor clock, falling back to
  /// `default` when none is set.
  #[inline]
  pub fn expired_kind_or_default_now(self, default: TimeoutKind) -> TimeoutKind {
    self.expired_kind_or_default(now_instant(), default)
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

  /// Reports which timeout fired on the active executor clock, if any.
  #[inline]
  pub fn expired_kind_now(self) -> Option<TimeoutKind> {
    self.expired_kind(now_instant())
  }

  /// Timeout kind reported when a budget-aware backoff wait expires.
  #[inline]
  pub fn backoff_timeout_kind(self) -> TimeoutKind {
    self
      .earliest_deadline_kind()
      .map_or(TimeoutKind::Statement, |(_, kind)| kind)
  }

  /// Converts a backoff wait failure observed under this budget into a base error.
  #[inline]
  pub fn backoff_error(self, err: BackoffErr) -> Error {
    match err {
      BackoffErr::Aborted => Error::Canceled,
      BackoffErr::TimedOut => Error::Timeout(self.backoff_timeout_kind()),
    }
  }
}
