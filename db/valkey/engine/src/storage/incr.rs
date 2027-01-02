//! Integer, floating-point and bounded/expiring increment commands.
use core::slice::Iter;

use anydb_spi_kv::KvStore;
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use itoa::Buffer;

use super::{
  Batch, FLOAT, Failure, INTEGER, Result, SYNTAX, SplitValue, TAG_STRING, WRONGTYPE,
  expire_index::IndexTarget, number, pack,
};

pub(super) const NAN_OR_INF: Failure =
  Failure::Command("ERR increment would produce NaN or Infinity");
const INVALID_BOUNDS: Failure =
  Failure::Command("ERR lower bound cannot be greater than upper bound");

/// Typed numeric increment/decrement command variant.
#[derive(Clone, Copy)]
pub(super) enum IncrOp {
  Incr,
  Decr,
  IncrBy,
  DecrBy,
  IncrByFloat,
  IncrEx,
}

#[derive(Clone, Copy)]
enum IncrExpiry {
  Persist,
  At(u64),
}

#[derive(Clone, Copy)]
enum IncrMode {
  Int(i64),
  Float(f64),
}

struct RawIncrExOpts<'a> {
  cond: Option<bool>,
  expiry: Option<IncrExpiry>,
  enx: bool,
  mode: Option<IncrMode>,
  lbound: Option<&'a [u8]>,
  ubound: Option<&'a [u8]>,
  saturate: bool,
}

enum IncrExDelta {
  Int {
    delta: i64,
    lbound: Option<i64>,
    ubound: Option<i64>,
  },
  Float {
    delta: f64,
    lbound: Option<f64>,
    ubound: Option<f64>,
  },
}

struct IncrExPlan {
  cond: Option<bool>,
  expiry: Option<IncrExpiry>,
  enx: bool,
  saturate: bool,
  delta: IncrExDelta,
}

enum IntOutcome {
  Applied { next: i64, delta: i64 },
  Rejected { current: i64 },
}

enum FloatOutcome {
  Applied { next: f64, delta: f64 },
  Rejected { current: f64 },
}

fn normalize_zero(value: f64) -> f64 {
  if value == 0.0 { 0.0 } else { value }
}

/// Parses a finite floating-point token, rejecting whitespace, NUL and `NaN`/`inf`.
pub(super) fn parse_finite_float(raw: &[u8]) -> Result<f64> {
  if raw.is_empty() || raw.iter().any(|b| b.is_ascii_whitespace() || *b == 0) {
    return Err(FLOAT);
  }
  let text = str::from_utf8(raw).map_err(|_| FLOAT)?;
  let value = text.parse::<f64>().map_err(|_| FLOAT)?;
  if value.is_nan() {
    return Err(FLOAT);
  }
  if !value.is_finite() {
    return Err(NAN_OR_INF);
  }
  Ok(normalize_zero(value))
}

/// Formats a finite `f64` cleanly without trailing zeros, trailing dot or `-0`.
///
/// Mirrors Valkey's `ld2string` decimal output without requiring extra crates.
pub(super) fn format_float(value: f64) -> String {
  if value == 0.0 {
    return "0".to_owned();
  }
  let mut text = value.to_string();
  if text.contains('.') {
    let trimmed_len = text.trim_end_matches('0').len();
    text.truncate(trimmed_len);
    if text.ends_with('.') {
      text.pop();
    }
  }
  text
}

fn parse_expiry(
  opts: &mut Iter<'_, CmdArg<'_>>,
  absolute: bool,
  scale: u64,
  now: u64,
) -> Result<IncrExpiry> {
  let n = number::<u64>(opts.next().ok_or(SYNTAX)?.as_bytes())?;
  if n == 0 {
    return Err(INTEGER);
  }
  let ts = n
    .checked_mul(scale)
    .and_then(|ms| ms.checked_add(if absolute { 0 } else { now }))
    .filter(|&x| x <= i64::MAX as u64)
    .ok_or(INTEGER)?;
  Ok(IncrExpiry::At(ts))
}

fn parse_increx_plan(args: &[CmdArg<'_>], now: u64) -> Result<IncrExPlan> {
  let mut raw = RawIncrExOpts {
    cond: None,
    expiry: None,
    enx: false,
    mode: None,
    lbound: None,
    ubound: None,
    saturate: false,
  };
  let mut opts = args.iter();
  while let Some(arg) = opts.next() {
    let opt = arg.as_bytes();
    if opt.eq_ignore_ascii_case(b"NX") {
      if raw.cond.is_some() {
        return Err(SYNTAX);
      }
      raw.cond = Some(false);
    } else if opt.eq_ignore_ascii_case(b"XX") {
      if raw.cond.is_some() {
        return Err(SYNTAX);
      }
      raw.cond = Some(true);
    } else if opt.eq_ignore_ascii_case(b"EX") {
      if raw.expiry.is_some() {
        return Err(SYNTAX);
      }
      raw.expiry = Some(parse_expiry(&mut opts, false, 1000, now)?);
    } else if opt.eq_ignore_ascii_case(b"PX") {
      if raw.expiry.is_some() {
        return Err(SYNTAX);
      }
      raw.expiry = Some(parse_expiry(&mut opts, false, 1, now)?);
    } else if opt.eq_ignore_ascii_case(b"EXAT") {
      if raw.expiry.is_some() {
        return Err(SYNTAX);
      }
      raw.expiry = Some(parse_expiry(&mut opts, true, 1000, now)?);
    } else if opt.eq_ignore_ascii_case(b"PXAT") {
      if raw.expiry.is_some() {
        return Err(SYNTAX);
      }
      raw.expiry = Some(parse_expiry(&mut opts, true, 1, now)?);
    } else if opt.eq_ignore_ascii_case(b"PERSIST") {
      if raw.expiry.is_some() {
        return Err(SYNTAX);
      }
      raw.expiry = Some(IncrExpiry::Persist);
    } else if opt.eq_ignore_ascii_case(b"ENX") {
      if raw.enx {
        return Err(SYNTAX);
      }
      raw.enx = true;
    } else if opt.eq_ignore_ascii_case(b"BYINT") {
      if raw.mode.is_some() {
        return Err(SYNTAX);
      }
      let n = number::<i64>(opts.next().ok_or(SYNTAX)?.as_bytes())?;
      raw.mode = Some(IncrMode::Int(n));
    } else if opt.eq_ignore_ascii_case(b"BYFLOAT") {
      if raw.mode.is_some() {
        return Err(SYNTAX);
      }
      let f = parse_finite_float(opts.next().ok_or(SYNTAX)?.as_bytes())?;
      raw.mode = Some(IncrMode::Float(f));
    } else if opt.eq_ignore_ascii_case(b"LBOUND") {
      if raw.lbound.is_some() {
        return Err(SYNTAX);
      }
      raw.lbound = Some(opts.next().ok_or(SYNTAX)?.as_bytes());
    } else if opt.eq_ignore_ascii_case(b"UBOUND") {
      if raw.ubound.is_some() {
        return Err(SYNTAX);
      }
      raw.ubound = Some(opts.next().ok_or(SYNTAX)?.as_bytes());
    } else if opt.eq_ignore_ascii_case(b"SATURATE") {
      if raw.saturate {
        return Err(SYNTAX);
      }
      raw.saturate = true;
    } else {
      return Err(SYNTAX);
    }
  }
  if raw.enx && !matches!(raw.expiry, Some(IncrExpiry::At(_))) {
    return Err(SYNTAX);
  }
  let delta = match raw.mode.unwrap_or(IncrMode::Int(1)) {
    IncrMode::Int(delta) => {
      let lbound = raw.lbound.map(number::<i64>).transpose()?;
      let ubound = raw.ubound.map(number::<i64>).transpose()?;
      if let (Some(lo), Some(hi)) = (lbound, ubound)
        && lo > hi
      {
        return Err(INVALID_BOUNDS);
      }
      IncrExDelta::Int {
        delta,
        lbound,
        ubound,
      }
    }
    IncrMode::Float(delta) => {
      let lbound = raw.lbound.map(parse_finite_float).transpose()?;
      let ubound = raw.ubound.map(parse_finite_float).transpose()?;
      if let (Some(lo), Some(hi)) = (lbound, ubound)
        && lo > hi
      {
        return Err(INVALID_BOUNDS);
      }
      IncrExDelta::Float {
        delta,
        lbound,
        ubound,
      }
    }
  };
  Ok(IncrExPlan {
    cond: raw.cond,
    expiry: raw.expiry,
    enx: raw.enx,
    saturate: raw.saturate,
    delta,
  })
}

fn resolve_expiry(old_expiry: u64, plan: &IncrExPlan) -> u64 {
  match plan.expiry {
    None => old_expiry,
    Some(IncrExpiry::Persist) => 0,
    Some(IncrExpiry::At(ts)) => {
      if plan.enx && old_expiry != 0 {
        old_expiry
      } else {
        ts
      }
    }
  }
}

fn apply_int_bounds(
  current: i64,
  delta: i64,
  lbound: Option<i64>,
  ubound: Option<i64>,
  saturate: bool,
) -> Result<IntOutcome> {
  // Use `i128` so bounds comparisons never overflow on extreme `i64` values.
  let raw_next = i128::from(current) + i128::from(delta);
  let explicit_below = lbound.is_some_and(|lo| raw_next < i128::from(lo));
  let explicit_above = ubound.is_some_and(|hi| raw_next > i128::from(hi));
  if !saturate && (explicit_below || explicit_above) {
    return Ok(IntOutcome::Rejected { current });
  }
  let lo = i128::from(lbound.unwrap_or(i64::MIN));
  let hi = i128::from(ubound.unwrap_or(i64::MAX));
  let clamped = if saturate {
    raw_next.clamp(lo, hi)
  } else {
    raw_next
  };
  let next = i64::try_from(clamped).map_err(|_| INTEGER)?;
  let applied = i64::try_from(i128::from(next) - i128::from(current)).map_err(|_| INTEGER)?;
  Ok(IntOutcome::Applied {
    next,
    delta: applied,
  })
}

fn apply_float_bounds(
  current: f64,
  delta: f64,
  lbound: Option<f64>,
  ubound: Option<f64>,
  saturate: bool,
) -> Result<FloatOutcome> {
  let raw_next = current + delta;
  if raw_next.is_nan() {
    return Err(NAN_OR_INF);
  }
  let next = if !raw_next.is_finite() {
    if saturate {
      if raw_next.is_sign_positive() {
        ubound.unwrap_or(f64::MAX)
      } else {
        lbound.unwrap_or(f64::MIN)
      }
    } else if (raw_next.is_sign_positive() && ubound.is_some())
      || (raw_next.is_sign_negative() && lbound.is_some())
    {
      return Ok(FloatOutcome::Rejected { current });
    } else {
      return Err(NAN_OR_INF);
    }
  } else {
    let explicit_below = lbound.is_some_and(|lo| raw_next < lo);
    let explicit_above = ubound.is_some_and(|hi| raw_next > hi);
    if !saturate && (explicit_below || explicit_above) {
      return Ok(FloatOutcome::Rejected { current });
    }
    let mut val = raw_next;
    if let Some(lo) = lbound
      && val < lo
    {
      val = lo;
    }
    if let Some(hi) = ubound
      && val > hi
    {
      val = hi;
    }
    val
  };
  let next = normalize_zero(next);
  let applied = normalize_zero(next - current);
  if !applied.is_finite() {
    return Err(NAN_OR_INF);
  }
  Ok(FloatOutcome::Applied {
    next,
    delta: applied,
  })
}

type StringEntry<'a> = (u64, &'a [u8]);

fn string_entry(value: Option<SplitValue<'_>>) -> Result<Option<StringEntry<'_>>> {
  match value {
    Some((expiry, TAG_STRING, raw)) => Ok(Some((expiry, raw))),
    Some(_) => Err(WRONGTYPE),
    None => Ok(None),
  }
}

impl<'a, K: KvStore> Batch<'a, K> {
  pub(super) async fn incr_cmd(
    &mut self,
    op: IncrOp,
    k: Vec<u8>,
    value: Option<SplitValue<'_>>,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    match op {
      IncrOp::Incr => self.incr_int(k, value, 1, false),
      IncrOp::Decr => self.incr_int(k, value, 1, true),
      IncrOp::IncrBy => {
        let [_, raw_delta] = args else {
          return Err(SYNTAX);
        };
        let delta = number::<i64>(raw_delta.as_bytes())?;
        self.incr_int(k, value, delta, false)
      }
      IncrOp::DecrBy => {
        let [_, raw_delta] = args else {
          return Err(SYNTAX);
        };
        let delta = number::<i64>(raw_delta.as_bytes())?;
        self.incr_int(k, value, delta, true)
      }
      IncrOp::IncrByFloat => {
        let [_, raw_delta] = args else {
          return Err(SYNTAX);
        };
        let delta = parse_finite_float(raw_delta.as_bytes())?;
        self.incr_float(k, value, delta)
      }
      IncrOp::IncrEx => self.incr_ex(k, value, &args[1..]),
    }
  }

  fn incr_int(
    &mut self,
    k: Vec<u8>,
    value: Option<SplitValue<'_>>,
    delta: i64,
    subtract: bool,
  ) -> Result<Reply> {
    let (expiry, raw) = string_entry(value)?.unwrap_or((0, b"0"));
    let current = number::<i64>(raw)?;
    // Use `checked_sub` directly so `DECRBY k i64::MIN` avoids negation overflow.
    let next = if subtract {
      current.checked_sub(delta)
    } else {
      current.checked_add(delta)
    }
    .ok_or(INTEGER)?;
    self.put(k, pack(Buffer::new().format(next).as_bytes(), expiry))?;
    Ok(Reply::Integer(next))
  }

  fn incr_float(&mut self, k: Vec<u8>, value: Option<SplitValue<'_>>, delta: f64) -> Result<Reply> {
    let (expiry, raw) = string_entry(value)?.unwrap_or((0, b"0"));
    let current = parse_finite_float(raw)?;
    let next = current + delta;
    if !next.is_finite() {
      return Err(NAN_OR_INF);
    }
    let formatted = format_float(normalize_zero(next)).into_bytes();
    self.put(k, pack(&formatted, expiry))?;
    Ok(Reply::Bulk(formatted))
  }

  fn write_increx(
    &mut self,
    k: Vec<u8>,
    old_expiry: u64,
    body: &[u8],
    new_expiry: u64,
  ) -> Result<()> {
    if new_expiry != 0 && new_expiry <= self.now {
      self.delete_main_key(k, old_expiry)
    } else {
      self.sync_expire_index(&k, old_expiry, new_expiry, IndexTarget::String)?;
      self.put(k, pack(body, new_expiry))
    }
  }

  fn incr_ex(
    &mut self,
    k: Vec<u8>,
    value: Option<SplitValue<'_>>,
    opts: &[CmdArg<'_>],
  ) -> Result<Reply> {
    // Parse and validate options before inspecting key existence or type.
    let plan = parse_increx_plan(opts, self.now)?;
    let entry = string_entry(value)?;
    if plan.cond == Some(true) && entry.is_none() {
      let applied = match plan.delta {
        IncrExDelta::Int { .. } => Reply::Integer(0),
        IncrExDelta::Float { .. } => Reply::Double(0.0),
      };
      return Ok(Reply::Array(vec![Reply::NullBulk, applied]));
    }
    let (old_expiry, raw) = entry.unwrap_or((0, b"0"));
    let skip_nx = plan.cond == Some(false) && entry.is_some();
    let new_expiry = resolve_expiry(old_expiry, &plan);
    match plan.delta {
      IncrExDelta::Int {
        delta,
        lbound,
        ubound,
      } => {
        let current = number::<i64>(raw)?;
        if skip_nx {
          return Ok(Reply::Array(vec![
            Reply::Integer(current),
            Reply::Integer(0),
          ]));
        }
        match apply_int_bounds(current, delta, lbound, ubound, plan.saturate)? {
          IntOutcome::Rejected { current } => Ok(Reply::Array(vec![
            Reply::Integer(current),
            Reply::Integer(0),
          ])),
          IntOutcome::Applied { next, delta } => {
            self.write_increx(
              k,
              old_expiry,
              Buffer::new().format(next).as_bytes(),
              new_expiry,
            )?;
            Ok(Reply::Array(vec![
              Reply::Integer(next),
              Reply::Integer(delta),
            ]))
          }
        }
      }
      IncrExDelta::Float {
        delta,
        lbound,
        ubound,
      } => {
        let current = parse_finite_float(raw)?;
        if skip_nx {
          return Ok(Reply::Array(vec![
            Reply::Double(current),
            Reply::Double(0.0),
          ]));
        }
        match apply_float_bounds(current, delta, lbound, ubound, plan.saturate)? {
          FloatOutcome::Rejected { current } => Ok(Reply::Array(vec![
            Reply::Double(current),
            Reply::Double(0.0),
          ])),
          FloatOutcome::Applied { next, delta } => {
            let formatted = format_float(next);
            self.write_increx(k, old_expiry, formatted.as_bytes(), new_expiry)?;
            Ok(Reply::Array(vec![
              Reply::Double(next),
              Reply::Double(delta),
            ]))
          }
        }
      }
    }
  }
}
