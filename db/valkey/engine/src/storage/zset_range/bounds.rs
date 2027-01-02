//! Bound parsing, option unification, and byte-range calculation for ZSet ranges.

use anydb_valkey_proto::CmdArg;

use super::{
  super::{
    Failure, Result, SYNTAX, float, number, prefix_end, range_bounds, zset::encode_ord_score,
  },
  ZsetRangeCmd,
};

pub(super) const SCORE_RANGE: Failure = Failure::Command("ERR min or max is not a float");
pub(super) const LEX_RANGE: Failure =
  Failure::Command("ERR min or max not valid string range item");
pub(super) const LIMIT_REQUIRES_BY: Failure = Failure::Command(
  "ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX",
);

/// Inclusive half-open KV byte range `[lo, hi)` where empty `hi` means unbounded.
pub(super) struct ByteRange {
  pub(super) lo: Vec<u8>,
  pub(super) hi: Vec<u8>,
}

/// One parsed floating-point score bound (`x`, `(x`, `-inf`, `+inf`).
#[derive(Clone, Copy)]
pub(super) struct ScoreBound {
  pub(super) val: f64,
  pub(super) exclusive: bool,
}

/// Closed or open score interval `[min, max]`.
#[derive(Clone, Copy)]
pub(super) struct ScoreRange {
  pub(super) min: ScoreBound,
  pub(super) max: ScoreBound,
}

impl ScoreRange {
  pub(super) fn is_empty(self) -> bool {
    self.min.val > self.max.val
      || (self.min.val == self.max.val && (self.min.exclusive || self.max.exclusive))
  }

  pub(super) fn contains(self, score: f64) -> bool {
    let above_min = if self.min.exclusive {
      score > self.min.val
    } else {
      score >= self.min.val
    };
    let below_max = if self.max.exclusive {
      score < self.max.val
    } else {
      score <= self.max.val
    };
    above_min && below_max
  }
}

/// One parsed lexicographical bound (`-`, `+`, `[x`, `(x`).
#[derive(Clone, Copy)]
pub(super) enum LexBound<'a> {
  MinInf,
  MaxInf,
  Value { val: &'a [u8], exclusive: bool },
}

/// Lexicographical interval `[min, max]`.
#[derive(Clone, Copy)]
pub(super) struct LexRange<'a> {
  pub(super) min: LexBound<'a>,
  pub(super) max: LexBound<'a>,
}

impl<'a> LexRange<'a> {
  pub(super) fn is_empty(self) -> bool {
    match (self.min, self.max) {
      (LexBound::MaxInf, _) | (_, LexBound::MinInf) => true,
      (
        LexBound::Value {
          val: min_v,
          exclusive: min_ex,
        },
        LexBound::Value {
          val: max_v,
          exclusive: max_ex,
        },
      ) => min_v > max_v || (min_v == max_v && (min_ex || max_ex)),
      _ => false,
    }
  }

  /// Reports whether `member` falls inside this lexicographical interval.
  pub(super) fn contains(self, member: &[u8]) -> bool {
    let above_min = match self.min {
      LexBound::MinInf => true,
      LexBound::MaxInf => false,
      LexBound::Value { val, exclusive } => {
        if exclusive {
          member > val
        } else {
          member >= val
        }
      }
    };
    if !above_min {
      return false;
    }
    match self.max {
      LexBound::MinInf => false,
      LexBound::MaxInf => true,
      LexBound::Value { val, exclusive } => {
        if exclusive {
          member < val
        } else {
          member <= val
        }
      }
    }
  }
}

/// Range selector mode shared by all range/store commands.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum RangeMode {
  Rank,
  Score,
  Lex,
}

/// Parsed bounds for rank, score, or lexicographical execution.
pub(super) enum RangeSpec<'a> {
  Rank { start: i64, stop: i64 },
  Score(ScoreRange),
  Lex(LexRange<'a>),
}

/// Unified parsed query for `ZRANGE`, legacy `Z*RANGE*`, and `ZRANGESTORE`.
pub(super) struct RangeQuery<'a> {
  pub(super) spec: RangeSpec<'a>,
  pub(super) rev: bool,
  pub(super) withscores: bool,
  pub(super) xx: bool,
  pub(super) offset: i64,
  pub(super) count: i64,
}

impl<'a> RangeQuery<'a> {
  /// Returns `true` when the `LIMIT` window statically yields zero items.
  pub(super) fn has_empty_limit(&self) -> bool {
    self.offset < 0 || self.count == 0
  }
}

/// Parses one Valkey score bound, rejecting NaN and invalid syntax.
pub(super) fn parse_score_bound(raw: &[u8]) -> Result<ScoreBound> {
  let (exclusive, body) = match raw.strip_prefix(b"(") {
    Some(rest) => (true, rest),
    None => (false, raw),
  };
  let val = float(body).map_err(|_| SCORE_RANGE)?;
  Ok(ScoreBound { val, exclusive })
}

/// Parses one Valkey lexicographical bound (`-`, `+`, `[x`, or `(x`).
pub(super) fn parse_lex_bound(raw: &[u8]) -> Result<LexBound<'_>> {
  match raw {
    b"-" => Ok(LexBound::MinInf),
    b"+" => Ok(LexBound::MaxInf),
    _ => {
      if let Some(val) = raw.strip_prefix(b"[") {
        Ok(LexBound::Value {
          val,
          exclusive: false,
        })
      } else if let Some(val) = raw.strip_prefix(b"(") {
        Ok(LexBound::Value {
          val,
          exclusive: true,
        })
      } else {
        Err(LEX_RANGE)
      }
    }
  }
}

/// Parses a `min max` pair as a score range.
pub(super) fn parse_score_range(min_raw: &[u8], max_raw: &[u8]) -> Result<ScoreRange> {
  Ok(ScoreRange {
    min: parse_score_bound(min_raw)?,
    max: parse_score_bound(max_raw)?,
  })
}

/// Parses a `min max` pair as a lexicographical range.
pub(super) fn parse_lex_range<'a>(min_raw: &'a [u8], max_raw: &'a [u8]) -> Result<LexRange<'a>> {
  Ok(LexRange {
    min: parse_lex_bound(min_raw)?,
    max: parse_lex_bound(max_raw)?,
  })
}

/// Normalizes rank bounds while clamping extreme negative/positive `i64` values.
pub(super) fn clamp_rank_bounds(len: usize, start: i64, stop: i64) -> Option<(usize, usize)> {
  if len == 0 {
    return None;
  }
  let len_i64 = i64::try_from(len).ok()?;
  if stop < -len_i64 || start >= len_i64 {
    return None;
  }
  let start = start.max(-len_i64);
  let stop = stop.min(len_i64 - 1);
  range_bounds(len, start, stop)
}

/// Appends an order-preserving big-endian `u64` score key to `prefix`.
pub(super) fn prefix_with_ord(prefix: &[u8], ord: u64) -> Vec<u8> {
  let bytes = ord.to_be_bytes();
  let mut out = Vec::with_capacity(prefix.len() + bytes.len());
  out.extend_from_slice(prefix);
  out.extend_from_slice(&bytes);
  out
}

/// Converts a score interval into exact half-open KV bounds under `prefix`.
pub(super) fn score_byte_range(prefix: &[u8], range: ScoreRange) -> Result<Option<ByteRange>> {
  if range.is_empty() {
    return Ok(None);
  }
  let min_ord = u64::from_be_bytes(encode_ord_score(range.min.val)?);
  let max_ord = u64::from_be_bytes(encode_ord_score(range.max.val)?);
  if min_ord > max_ord || (min_ord == max_ord && (range.min.exclusive || range.max.exclusive)) {
    return Ok(None);
  }
  let lo_ord = if range.min.exclusive {
    let Some(next) = min_ord.checked_add(1) else {
      return Ok(None);
    };
    next
  } else {
    min_ord
  };
  let hi_ord = if range.max.exclusive {
    Some(max_ord)
  } else {
    max_ord.checked_add(1)
  };
  if let Some(hi_ord) = hi_ord
    && lo_ord >= hi_ord
  {
    return Ok(None);
  }
  let lo = prefix_with_ord(prefix, lo_ord);
  let hi = hi_ord.map_or_else(|| prefix_end(prefix), |h| prefix_with_ord(prefix, h));
  Ok(Some(ByteRange { lo, hi }))
}

/// Converts a lex interval into exact KV bounds when all members share one score prefix.
pub(super) fn lex_byte_range(lex_prefix: &[u8], range: LexRange<'_>) -> Option<ByteRange> {
  if range.is_empty() {
    return None;
  }
  let lo = match range.min {
    LexBound::MinInf => lex_prefix.to_vec(),
    LexBound::MaxInf => return None,
    LexBound::Value { val, exclusive } => {
      let mut out = Vec::with_capacity(lex_prefix.len() + val.len() + usize::from(exclusive));
      out.extend_from_slice(lex_prefix);
      out.extend_from_slice(val);
      if exclusive {
        out.push(0);
      }
      out
    }
  };
  let hi = match range.max {
    LexBound::MinInf => return None,
    LexBound::MaxInf => prefix_end(lex_prefix),
    LexBound::Value { val, exclusive } => {
      let mut out = Vec::with_capacity(lex_prefix.len() + val.len() + usize::from(!exclusive));
      out.extend_from_slice(lex_prefix);
      out.extend_from_slice(val);
      if !exclusive {
        out.push(0);
      }
      out
    }
  };
  if !hi.is_empty() && lo >= hi {
    return None;
  }
  Some(ByteRange { lo, hi })
}

#[derive(Clone, Copy)]
struct OptRules {
  fixed_mode: Option<RangeMode>,
  fixed_rev: bool,
  allow_by: bool,
  allow_rev: bool,
  allow_limit: bool,
  allow_withscores: bool,
  allow_xx: bool,
  bounds_at: usize,
}

fn opt_rules(cmd: ZsetRangeCmd) -> Result<OptRules> {
  Ok(match cmd {
    ZsetRangeCmd::Zrange => OptRules {
      fixed_mode: None,
      fixed_rev: false,
      allow_by: true,
      allow_rev: true,
      allow_limit: true,
      allow_withscores: true,
      allow_xx: true,
      bounds_at: 1,
    },
    ZsetRangeCmd::ZrangeStore => OptRules {
      fixed_mode: None,
      fixed_rev: false,
      allow_by: true,
      allow_rev: true,
      allow_limit: true,
      allow_withscores: false,
      allow_xx: false,
      bounds_at: 2,
    },
    ZsetRangeCmd::ZrevRange => OptRules {
      fixed_mode: Some(RangeMode::Rank),
      fixed_rev: true,
      allow_by: false,
      allow_rev: false,
      allow_limit: false,
      allow_withscores: true,
      allow_xx: true,
      bounds_at: 1,
    },
    ZsetRangeCmd::ZrangeByScore => OptRules {
      fixed_mode: Some(RangeMode::Score),
      fixed_rev: false,
      allow_by: false,
      allow_rev: false,
      allow_limit: true,
      allow_withscores: true,
      allow_xx: true,
      bounds_at: 1,
    },
    ZsetRangeCmd::ZrevRangeByScore => OptRules {
      fixed_mode: Some(RangeMode::Score),
      fixed_rev: true,
      allow_by: false,
      allow_rev: false,
      allow_limit: true,
      allow_withscores: true,
      allow_xx: true,
      bounds_at: 1,
    },
    ZsetRangeCmd::ZrangeByLex => OptRules {
      fixed_mode: Some(RangeMode::Lex),
      fixed_rev: false,
      allow_by: false,
      allow_rev: false,
      allow_limit: true,
      allow_withscores: false,
      allow_xx: true,
      bounds_at: 1,
    },
    ZsetRangeCmd::ZrevRangeByLex => OptRules {
      fixed_mode: Some(RangeMode::Lex),
      fixed_rev: true,
      allow_by: false,
      allow_rev: false,
      allow_limit: true,
      allow_withscores: false,
      allow_xx: true,
      bounds_at: 1,
    },
    _ => return Err(SYNTAX),
  })
}

/// Parses `ZRANGE`, legacy `Z*RANGE*`, and `ZRANGESTORE` into one unified query.
pub(super) fn parse_range_query<'a>(
  cmd: ZsetRangeCmd,
  args: &'a [CmdArg<'_>],
) -> Result<RangeQuery<'a>> {
  let rules = opt_rules(cmd)?;
  let opts_at = rules.bounds_at + 2;
  if args.len() < opts_at {
    return Err(SYNTAX);
  }
  let arg1 = args[rules.bounds_at].as_bytes();
  let arg2 = args[rules.bounds_at + 1].as_bytes();
  let opts = &args[opts_at..];

  let mut mode = rules.fixed_mode;
  let mut rev = rules.fixed_rev;
  let mut withscores = false;
  let mut xx = false;
  let mut has_limit = false;
  let mut offset = 0_i64;
  let mut count = -1_i64;

  let mut idx = 0_usize;
  while let Some(arg) = opts.get(idx) {
    let opt = arg.as_bytes();
    idx += 1;
    if opt.eq_ignore_ascii_case(b"BYSCORE") {
      if !rules.allow_by || mode == Some(RangeMode::Lex) {
        return Err(SYNTAX);
      }
      mode = Some(RangeMode::Score);
    } else if opt.eq_ignore_ascii_case(b"BYLEX") {
      if !rules.allow_by || mode == Some(RangeMode::Score) {
        return Err(SYNTAX);
      }
      mode = Some(RangeMode::Lex);
    } else if opt.eq_ignore_ascii_case(b"REV") {
      if !rules.allow_rev {
        return Err(SYNTAX);
      }
      rev = true;
    } else if opt.eq_ignore_ascii_case(b"WITHSCORES") {
      if !rules.allow_withscores {
        return Err(SYNTAX);
      }
      withscores = true;
    } else if opt.eq_ignore_ascii_case(b"XX") {
      if !rules.allow_xx {
        return Err(SYNTAX);
      }
      xx = true;
    } else if opt.eq_ignore_ascii_case(b"LIMIT") {
      if !rules.allow_limit {
        return Err(SYNTAX);
      }
      let off_arg = opts.get(idx).ok_or(SYNTAX)?;
      let cnt_arg = opts.get(idx + 1).ok_or(SYNTAX)?;
      idx += 2;
      offset = number::<i64>(off_arg.as_bytes())?;
      count = number::<i64>(cnt_arg.as_bytes())?;
      has_limit = true;
    } else {
      return Err(SYNTAX);
    }
  }

  let mode = mode.unwrap_or(RangeMode::Rank);
  if has_limit && mode == RangeMode::Rank {
    return Err(LIMIT_REQUIRES_BY);
  }
  if withscores && mode == RangeMode::Lex {
    return Err(SYNTAX);
  }

  let spec = match mode {
    RangeMode::Rank => RangeSpec::Rank {
      start: number::<i64>(arg1)?,
      stop: number::<i64>(arg2)?,
    },
    RangeMode::Score => {
      let (min_raw, max_raw) = if rev { (arg2, arg1) } else { (arg1, arg2) };
      RangeSpec::Score(parse_score_range(min_raw, max_raw)?)
    }
    RangeMode::Lex => {
      let (min_raw, max_raw) = if rev { (arg2, arg1) } else { (arg1, arg2) };
      RangeSpec::Lex(parse_lex_range(min_raw, max_raw)?)
    }
  };

  Ok(RangeQuery {
    spec,
    rev,
    withscores,
    xx,
    offset,
    count,
  })
}

/// Parses optional `WITHSCORE` flag for `ZRANK` and `ZREVRANK`.
pub(super) fn parse_rank_opts(args: &[CmdArg<'_>]) -> Result<bool> {
  match args {
    [_, _] => Ok(false),
    [_, _, flag] if flag.as_bytes().eq_ignore_ascii_case(b"WITHSCORE") => Ok(true),
    _ => Err(SYNTAX),
  }
}

fn take_window(
  items: &[(Vec<u8>, f64)],
  rev: bool,
  offset: i64,
  count: i64,
  pred: impl Fn(&(Vec<u8>, f64)) -> bool,
) -> Vec<(Vec<u8>, f64)> {
  if offset < 0 || count == 0 {
    return Vec::new();
  }
  let Ok(skip) = usize::try_from(offset) else {
    return Vec::new();
  };
  let limit = if count < 0 {
    usize::MAX
  } else if let Ok(n) = usize::try_from(count) {
    n
  } else {
    usize::MAX
  };
  if rev {
    items
      .iter()
      .rev()
      .filter(|item| pred(item))
      .skip(skip)
      .take(limit)
      .cloned()
      .collect()
  } else {
    items
      .iter()
      .filter(|item| pred(item))
      .skip(skip)
      .take(limit)
      .cloned()
      .collect()
  }
}

pub(super) fn resolve_inline_range_entries(
  items: &[(Vec<u8>, f64)],
  query: &RangeQuery<'_>,
) -> Vec<(Vec<u8>, f64)> {
  if items.is_empty() {
    return Vec::new();
  }
  match query.spec {
    RangeSpec::Rank { start, stop } => {
      let Some((lo, hi)) = clamp_rank_bounds(items.len(), start, stop) else {
        return Vec::new();
      };
      if !query.rev {
        return items[lo..=hi].to_vec();
      }
      let rev_lo = (items.len() - 1) - hi;
      let rev_hi = (items.len() - 1) - lo;
      let mut out = items[rev_lo..=rev_hi].to_vec();
      out.reverse();
      out
    }
    RangeSpec::Score(range) => {
      if range.is_empty() {
        return Vec::new();
      }
      take_window(
        items,
        query.rev,
        query.offset,
        query.count,
        |&(_, score)| range.contains(score),
      )
    }
    RangeSpec::Lex(range) => {
      if range.is_empty() {
        return Vec::new();
      }
      take_window(
        items,
        query.rev,
        query.offset,
        query.count,
        |(member, _)| range.contains(member),
      )
    }
  }
}
