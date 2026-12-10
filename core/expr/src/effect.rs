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

use jiff::tz::{Offset, TimeZone};

/// Effects and session facts bound to one evaluated statement.
#[derive(Debug, Default, PartialEq)]
pub struct EvalEffect {
  /// `(channel, payload)` pairs raised by `Notify`, in evaluation order.
  pub notify_li: Vec<(String, String)>,
  /// Total seconds requested by `Sleep`, summed in evaluation order.
  pub sleep_sec: f64,
  /// Session time zone used by calendar built-ins.
  time_zone: Option<TimeZone>,
}

impl EvalEffect {
  /// Parses and stores the session `timezone` value.
  ///
  /// Both IANA names and numeric offsets are accepted; an unknown spelling
  /// falls back to UTC so a stale setting never fails a valid statement.
  pub fn set_time_zone_name(&mut self, name: &str) {
    self.time_zone = Some(parse_time_zone(name));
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
  TimeZone::UTC
}

fn parse_fixed_offset(raw: &str) -> Option<TimeZone> {
  let (sign, rest) = if let Some(rest) = raw.strip_prefix('+') {
    (1_i32, rest)
  } else {
    (-1_i32, raw.strip_prefix('-')?)
  };
  let (hour, minute, second): (i32, i32, i32) = if let Some((hour, minute)) = rest.split_once(':') {
    let mut part_iter = minute.split(':');
    let minute = part_iter.next()?.parse().ok()?;
    let second = part_iter.next().map_or(Some(0), |part| part.parse().ok())?;
    (hour.parse().ok()?, minute, second)
  } else if rest.len() == 4 {
    (rest[..2].parse().ok()?, rest[2..].parse().ok()?, 0)
  } else {
    (rest.parse().ok()?, 0, 0)
  };
  if !(0..=15).contains(&hour) || minute > 59 || second > 59 {
    return None;
  }
  let total = sign * (hour * 3_600 + minute * 60 + second);
  Offset::from_seconds(total).ok().map(TimeZone::fixed)
}
