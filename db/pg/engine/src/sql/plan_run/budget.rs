//! Statement timeout budget wrapper, abortable delay, and retry classification.

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};

#[cfg(feature = "cron")]
use anydb_base::SQLSTATE_UNIQUE_VIOLATION;
use anydb_base::{
  SQLSTATE_DEADLOCK_DETECTED, SQLSTATE_IO_ERROR, SQLSTATE_LOCK_NOT_AVAILABLE,
  SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_SERIALIZATION_FAILURE, now_instant,
};
#[cfg(feature = "cron")]
use anydb_expr::ExprId;
use anydb_expr::{ExprNode, FuncId};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use hio_ctrl::ExpBackoff;
use hio_exec::Elapsed;

use super::super::*;

/// Retry class for standalone autocommit statements hitting transient failures.
#[derive(Clone, Copy)]
pub(super) enum AutocommitRetryKind {
  Insert,
  Select,
  #[cfg(feature = "cron")]
  Cron,
}

/// Bounded retry cap for table-lock guard checks in `dispatch.rs` (~4s mean
/// under `ExpBackoff::cas()`, clamped by `TimeoutBudget`).
pub(in crate::sql) const MAX_AUTOCOMMIT_INSERT_RETRY: u32 = 480;

/// Time budget for standalone autocommit statement replay across multi-node
/// failover windows (~2s lease/election convergence plus route refresh).
pub(super) const AUTOCOMMIT_RETRY_WINDOW: Duration = Duration::from_millis(4_000);

/// Jittered backoff policy for autocommit retries (1ms..64ms).
pub(super) const AUTOCOMMIT_RETRY_BACKOFF: ExpBackoff = ExpBackoff::new(1_000, 64_000, 6);

/// Whether a plan is a side-effect-free single-node `INSERT ... VALUES` that is
/// safe to replay under autocommit after a rolled-back transient failure.
pub(super) fn is_retryable_autocommit_insert_plan<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  catalog: &EmbedCatalog,
  plan: &PlanIr,
) -> bool {
  if !plan.dml_cte_li.is_empty()
    || !plan.recursive_cte_li.is_empty()
    || !plan.sequence_li.is_empty()
    || plan.has_materialized_cte()
  {
    return false;
  }
  let Some(PlanNode::Insert(insert)) = plan.node(plan.root()) else {
    return false;
  };
  if insert.source_plan.is_some()
    || !insert.returning_li.is_empty()
    || insert.on_conflict.is_some()
    || engine.tier2.has_trigger(insert.table_id.get())
  {
    return false;
  }
  let Some(table) = catalog.table_by_id(insert.table_id) else {
    return false;
  };
  let meta = &table.meta;
  if meta.identity_col.is_some() {
    return false;
  }
  // Skip retries if any column default may invoke `nextval(...)`.
  !meta.column_li.iter().any(|col| {
    matches!(
      &col.default_val,
      Some(OwnedDatum::Text(expr)) if expr.to_ascii_lowercase().contains("nextval")
    )
  })
}

fn is_retryable_io_diag(msg: &str) -> bool {
  msg.starts_with("region error:")
    || msg.starts_with("stale epoch:")
    || msg.starts_with("storage unavailable: unconfirmed read floor")
}

/// Whether a rolled-back autocommit insert error is transient and replayable.
///
/// Explicitly excludes `Undetermined`, `AlreadyExist` (`23505`), and explicit
/// lock timeouts (`55P03` messages containing `timeout`).
pub(in crate::sql) fn is_retryable_autocommit_insert_diag(diag: &PgDiag) -> bool {
  match diag.sqlstate {
    SQLSTATE_SERIALIZATION_FAILURE | SQLSTATE_DEADLOCK_DETECTED => true,
    SQLSTATE_LOCK_NOT_AVAILABLE => !diag.message.contains("timeout"),
    SQLSTATE_PROGRAM_LIMIT_EXCEEDED => diag.message.contains("retry attempts exhausted"),
    SQLSTATE_IO_ERROR => is_retryable_io_diag(&diag.message),
    _ => false,
  }
}

/// Whether a plan is a standalone autocommit `SELECT` invoking a `cron.*` extension
/// function that may safely converge by replaying on a fresh transaction snapshot.
#[cfg(feature = "cron")]
pub(super) fn is_retryable_autocommit_cron_plan(plan: &PlanIr) -> bool {
  if plan.stmt_kind() != StmtKind::Select
    || !plan.dml_cte_li.is_empty()
    || !plan.recursive_cte_li.is_empty()
    || !plan.sequence_li.is_empty()
    || plan.has_materialized_cte()
    || plan.func_name_li.is_empty()
  {
    return false;
  }
  plan.expr_node_li.iter().enumerate().any(|(idx, node)| {
    let ExprNode::FuncCall { id, .. } = node else {
      return false;
    };
    if *id != FuncId::ExtFunc {
      return false;
    }
    let Ok(expr_idx) = u32::try_from(idx) else {
      return false;
    };
    let Some(name) = plan.func_name(ExprId(expr_idx)) else {
      return false;
    };
    matches!(
      name.to_ascii_lowercase().as_str(),
      "schedule"
        | "cron.schedule"
        | "schedule_in_database"
        | "cron.schedule_in_database"
        | "unschedule"
        | "cron.unschedule"
        | "alter_job"
        | "cron.alter_job"
    )
  })
}

/// Whether a plan is a pure read-only autocommit `SELECT` safe to replay on
/// transient routing or storage failover errors.
pub(super) fn is_retryable_autocommit_select_plan(plan: &PlanIr) -> bool {
  plan.stmt_kind() == StmtKind::Select
    && plan.dml_cte_li.is_empty()
    && plan.recursive_cte_li.is_empty()
    && plan.sequence_li.is_empty()
    && plan.dml_sequence_li.is_empty()
    && plan.lock_li.is_empty()
    && !plan.has_materialized_cte()
    && !plan
      .node_li
      .iter()
      .any(|node| matches!(node, PlanNode::TableFunc(_)))
    && !plan.expr_node_li.iter().any(|expr| {
      matches!(
        expr,
        ExprNode::FuncCall {
          id: FuncId::ExtFunc,
          ..
        }
      )
    })
}

/// Whether an autocommit read-only `SELECT` error is transient and replayable.
pub(super) fn is_retryable_autocommit_select_diag(diag: &PgDiag) -> bool {
  match diag.sqlstate {
    SQLSTATE_SERIALIZATION_FAILURE | SQLSTATE_DEADLOCK_DETECTED => true,
    SQLSTATE_PROGRAM_LIMIT_EXCEEDED => diag.message.contains("retry attempts exhausted"),
    SQLSTATE_IO_ERROR => is_retryable_io_diag(&diag.message),
    _ => false,
  }
}

/// Dispatches retry classification for a rolled-back autocommit statement.
pub(super) fn is_retryable_autocommit_diag(kind: AutocommitRetryKind, diag: &PgDiag) -> bool {
  match kind {
    AutocommitRetryKind::Insert => is_retryable_autocommit_insert_diag(diag),
    AutocommitRetryKind::Select => is_retryable_autocommit_select_diag(diag),
    #[cfg(feature = "cron")]
    AutocommitRetryKind::Cron => is_retryable_autocommit_cron_diag(diag),
  }
}

/// Whether a rolled-back autocommit `cron.*` invocation conflict can converge on retry.
#[cfg(feature = "cron")]
pub(super) fn is_retryable_autocommit_cron_diag(diag: &PgDiag) -> bool {
  diag.sqlstate == SQLSTATE_UNIQUE_VIOLATION || is_retryable_autocommit_insert_diag(diag)
}

/// Single-storage budget wrapper so `fut` is never duplicated in coroutine state.
enum BudgetFut<F, T> {
  Plain(F),
  Timed { fut: T, budget: TimeoutBudget },
}

impl<O, F: Future<Output = PgResult<O>>, T: Future<Output = Result<PgResult<O>, Elapsed>>> Future
  for BudgetFut<F, T>
{
  type Output = PgResult<O>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: `self` is pinned and each variant's inner future is never moved out.
    let this = unsafe { self.get_unchecked_mut() };
    match this {
      // SAFETY: `fut` is structurally pinned inside `Self::Plain`.
      Self::Plain(fut) => unsafe { Pin::new_unchecked(fut) }.poll(cx),
      Self::Timed { fut, budget } => {
        // SAFETY: `fut` is structurally pinned inside `Self::Timed`.
        match unsafe { Pin::new_unchecked(fut) }.poll(cx) {
          Poll::Pending => Poll::Pending,
          Poll::Ready(Ok(res)) => Poll::Ready(res),
          Poll::Ready(Err(_)) => {
            let kind = budget.expired_kind_now().unwrap_or(TimeoutKind::Statement);
            Poll::Ready(Err(pg_error(kind.sqlstate(), kind.message())))
          }
        }
      }
    }
  }
}

#[inline]
pub(super) fn run_with_budget<O>(
  budget: TimeoutBudget,
  fut: impl Future<Output = PgResult<O>>,
) -> impl Future<Output = PgResult<O>> {
  match budget.effective_deadline() {
    Some(deadline) => BudgetFut::Timed {
      fut: timeout_at(deadline, fut),
      budget,
    },
    None => BudgetFut::Plain(fut),
  }
}

/// Sleeps for `sec` seconds while yielding to a cancel request.
///
/// The sleep stays inside the statement and transaction deadline domain: when
/// the remaining budget of `budget` fires first, the sleep is interrupted with
/// the matching timeout diagnostic instead of outliving the statement.
pub(crate) async fn delay_abortable(
  sec: f64,
  abort: &AbortToken,
  budget: TimeoutBudget,
) -> PgResult<()> {
  if !sec.is_finite() || sec <= 0.0 {
    return Ok(());
  }
  let end = now_instant() + Duration::from_secs_f64(sec.min(86_400.0));
  let deadline = budget
    .effective_deadline()
    .map_or(end, |limit| limit.min(end));
  let canceled = || {
    pg_error(
      SQLSTATE_QUERY_CANCELED,
      "canceling statement due to user request",
    )
  };
  if abort.is_aborted() {
    return Err(canceled());
  }
  // One deadline timer raced against cancellation: an idle sleep costs one
  // wake-up at the requested instant instead of a 10 ms polling loop.
  match select(
    sleep(deadline.saturating_duration_since(now_instant())),
    abort.aborted(),
  )
  .await
  {
    Either::Left(()) => {
      // The runtime timer can lead Instant slightly. Its scheduled wake is a
      // lower bound, whether the budget or the requested sleep finished first.
      if let Some(kind) = budget.expired_kind(now_instant().max(deadline)) {
        return Err(pg_error(kind.sqlstate(), kind.message()));
      }
      Ok(())
    }
    Either::Right(()) => Err(canceled()),
  }
}
