//! Deferred session effects of scalar functions whose SQL result is `void`.
//!
//! `pg_sleep` and `pg_notify` are ordinary expression nodes, so they must be
//! evaluable inside projections, filters, subqueries and CTEs. Their real work
//! belongs to the owning session: a notification is staged in the transaction
//! and a sleep must stay cancellable. The session owns one [`EvalEffect`] for
//! the duration of a statement and binds it to every [`EvalCtx`] that evaluates
//! that statement, so concurrent coroutines on the same core can never observe
//! each other's collector.
//!
//! [`EvalCtx`]: crate::EvalCtx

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
  pub(crate) fn push_notify(&mut self, channel: &str, payload: &str) {
    self.notify_li.push((channel.into(), payload.into()));
  }

  /// Adds the duration requested by one `pg_sleep` call.
  pub(crate) fn add_sleep(&mut self, sec: f64) {
    if sec.is_finite() && sec > 0.0 {
      self.sleep_sec += sec;
    }
  }
}
