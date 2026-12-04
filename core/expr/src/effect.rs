//! Deferred session effects of scalar functions whose SQL result is `void`.
//!
//! `pg_sleep` and `pg_notify` are ordinary expression nodes, so they must be
//! evaluable inside projections, filters, subqueries and CTEs. Their real work
//! belongs to the owning session: a notification is staged in the transaction
//! and a sleep must stay cancellable. The engine installs a collector for the
//! duration of one statement; the scalar kernel appends effects and returns
//! `NULL`, and the session drains the collector after execution.
//!
//! Collectors form a stack so a statement executed from inside another one
//! (a PL/pgSQL routine invoking SQL) keeps both scopes independent.

use core::cell::RefCell;
use std::rc::Rc;

use crate::error::{Error, Result};

/// Effects raised by one evaluated statement.
#[derive(Debug, Default, PartialEq)]
pub struct EvalEffect {
  /// `(channel, payload)` pairs raised by `pg_notify`, in evaluation order.
  pub notify_li: Vec<(String, String)>,
  /// Total seconds requested by `pg_sleep`, summed in evaluation order.
  pub sleep_sec: f64,
}

impl EvalEffect {
  /// Records one `pg_notify` call.
  fn push_notify(&mut self, channel: &str, payload: &str) {
    self.notify_li.push((channel.into(), payload.into()));
  }

  /// Adds the duration requested by one `pg_sleep` call.
  fn add_sleep(&mut self, sec: f64) {
    if sec.is_finite() && sec > 0.0 {
      self.sleep_sec += sec;
    }
  }
}

/// Shared collector handle owned by the executing session.
pub type EvalEffectCell = Rc<RefCell<EvalEffect>>;

thread_local! {
  static COLLECTOR_STACK: RefCell<Vec<EvalEffectCell>> = const { RefCell::new(Vec::new()) };
}

/// Starts collecting effects for one statement and returns its collector.
pub fn eval_effect_start() -> EvalEffectCell {
  let cell = Rc::new(RefCell::new(EvalEffect::default()));
  COLLECTOR_STACK.with(|stack| stack.borrow_mut().push(Rc::clone(&cell)));
  cell
}

/// Stops the innermost collection and hands its collector back to the caller.
pub fn eval_effect_finish() -> Option<EvalEffectCell> {
  COLLECTOR_STACK.with(|stack| stack.borrow_mut().pop())
}

/// Appends one `pg_notify` effect to the active collector.
///
/// # Errors
///
/// Fails when no session installed a collector, so a missing session boundary
/// is reported instead of silently dropping the notification.
pub(crate) fn notify_push(channel: &str, payload: &str) -> Result<()> {
  with_active(|effect| effect.push_notify(channel, payload))
}

/// Adds one `pg_sleep` duration to the active collector.
///
/// # Errors
///
/// Fails when no session installed a collector.
pub(crate) fn sleep_add(sec: f64) -> Result<()> {
  with_active(|effect| effect.add_sleep(sec))
}

fn with_active(apply: impl FnOnce(&mut EvalEffect)) -> Result<()> {
  COLLECTOR_STACK.with(|stack| {
    let stack = stack.borrow();
    let Some(cell) = stack.last() else {
      return Err(Error::InvalidArgument(
        "system function requires session context",
      ));
    };
    apply(&mut cell.borrow_mut());
    Ok(())
  })
}
