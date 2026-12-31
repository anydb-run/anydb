//! Deferred session effects of scalar functions whose SQL result is `void`.
//!
//! `Sleep` and `Notify` are ordinary expression nodes, so they must be
//! evaluable inside projections, filters, subqueries and CTEs. Their real work
//! belongs to the owning session: a notification is staged in the transaction
//! and a sleep must stay cancellable. The session owns one [`EvalEffect`] for
//! the duration of a statement and binds it to every [`EvalCtx`] that evaluates
//! that statement, so concurrent coroutines on the same core can never observe
//! each other's collector.
//!
//! [`EvalCtx`]: crate::EvalCtx

use jiff::tz::TimeZone;

use crate::eval::zone::parse_fixed_offset;

/// Effects and session facts bound to one evaluated statement.
#[derive(Debug, Default, PartialEq)]
pub struct EvalEffect {
  /// `(channel, payload)` pairs raised by `Notify`, in evaluation order.
  pub notify_li: Vec<(String, String)>,
  /// Total seconds requested by `Sleep`, summed in evaluation order.
  pub sleep_sec: f64,
  /// Session time zone used by calendar built-ins.
  time_zone: Option<TimeZone>,
  /// Original session time zone spelling, kept for cross-core propagation.
  time_zone_name: Option<String>,
}

impl EvalEffect {
  /// Parses and stores the session `timezone` value.
  ///
  /// IANA names, ISO numeric offsets and POSIX spellings such as `UTC+8` are
  /// accepted; an unknown spelling falls back to UTC so a stale setting never
  /// fails a valid statement.
  pub fn set_time_zone_name(&mut self, name: &str) {
    self.time_zone = Some(parse_time_zone(name));
    self.time_zone_name = Some(name.trim().to_owned());
  }

  /// Original session time zone spelling, if one was set for this statement.
  pub fn time_zone_name(&self) -> Option<&str> {
    self.time_zone_name.as_deref()
  }

  /// Session time zone bound to this statement.
  pub fn time_zone(&self) -> Option<TimeZone> {
    self.time_zone.clone()
  }
  /// Records one `Notify` call.
  pub(crate) fn push_notify(&mut self, channel: &str, payload: &str) {
    self.notify_li.push((channel.into(), payload.into()));
  }

  /// Adds the duration requested by one `Sleep` call.
  pub(crate) fn add_sleep(&mut self, sec: f64) {
    if sec.is_finite() && sec > 0.0 {
      self.sleep_sec += sec;
    }
  }
}

fn parse_time_zone(raw: &str) -> TimeZone {
  let raw = raw.trim();
  if let Ok(zone) = TimeZone::get(raw) {
    return zone;
  }
  if let Some(zone) = parse_fixed_offset(raw) {
    return zone;
  }
  // `UTC+8` and `GMT-5` are POSIX zones, whose offset sign is inverted.
  if let Ok(zone) = TimeZone::posix(raw) {
    return zone;
  }
  TimeZone::UTC
}
