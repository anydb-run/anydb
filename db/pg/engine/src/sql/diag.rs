//! Timeout budget and diagnostic conversion helpers.

use core::fmt::Display;

use anydb_spi_kv::KvErr;

use super::*;

pub(crate) fn check_deadline(budget: TimeoutBudget) -> PgResult<()> {
  if let Some(kind) = budget.expired_kind_now() {
    return Err(pg_error(kind.sqlstate(), kind.message()));
  }
  Ok(())
}

pub(super) fn deadline(ms: u64, now: Instant) -> Option<Instant> {
  (ms != 0)
    .then(|| Duration::from_millis(ms))
    .and_then(|span| now.checked_add(span))
}

pub(super) fn stricter(left: TimeoutBudget, right: TimeoutBudget) -> TimeoutBudget {
  TimeoutBudget::new(
    earlier(left.stmt_deadline, right.stmt_deadline),
    earlier(left.txn_deadline, right.txn_deadline),
    earlier(left.lock_deadline, right.lock_deadline),
  )
}

pub(super) fn earlier(left: Option<Instant>, right: Option<Instant>) -> Option<Instant> {
  match (left, right) {
    (Some(left), Some(right)) => Some(left.min(right)),
    (Some(deadline), None) | (None, Some(deadline)) => Some(deadline),
    (None, None) => None,
  }
}

pub(super) fn plan_diag(err: PlanError) -> Box<PgDiag> {
  Box::new(err.to_diag())
}

pub(crate) fn store_error_diag(err: StoreError) -> Box<PgDiag> {
  let message = match &err {
    StoreError::Serialization(_) => {
      String::from("could not serialize access due to read/write dependencies among transactions")
    }
    StoreError::Kv(KvErr::AlreadyExists) => {
      String::from("duplicate key value violates unique constraint")
    }
    _ => err.to_string(),
  };
  pg_error(err.sqlstate(), message)
}

pub(super) fn internal(message: &str) -> Box<PgDiag> {
  pg_error(SQLSTATE_INTERNAL_ERROR, message)
}

/// Attaches a secondary cleanup/rollback failure onto `primary` without
/// replacing its SQLSTATE or primary message.
pub(crate) fn attach_secondary_detail(
  mut primary: Box<PgDiag>,
  label: &str,
  secondary: impl Display,
) -> Box<PgDiag> {
  let note = format!("{label}: {secondary}");
  let detail = match primary.detail.take() {
    Some(prev) => format!("{prev}; {note}"),
    None => note,
  };
  primary.detail = Some(LocalHipStr::from(detail));
  primary
}
