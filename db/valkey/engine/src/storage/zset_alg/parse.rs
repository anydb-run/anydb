//! Argument parsing, access checks, and score aggregation helpers for ZSet algebra.

use core::cmp::Ordering;

use anydb_valkey_proto::CmdArg;

use super::super::{Failure, Result, SYNTAX, float, number};
use crate::Access;

const NUMKEYS_EXCEEDS_ARGS: Failure =
  Failure::Command("ERR Number of keys can't be greater than number of args");
const LIMIT_NEGATIVE: Failure = Failure::Command("ERR LIMIT can't be negative");
const WEIGHT_FLOAT: Failure = Failure::Command("ERR weight value is not a float");

/// Sorted-set algebra commands operating across one or more sorted-set or set keys.
#[derive(Clone, Copy)]
pub(in crate::storage) enum ZsetAlgCmd {
  Zdiff,
  ZdiffStore,
  Zinter,
  ZinterCard,
  ZinterStore,
  Zunion,
  ZunionStore,
}

#[derive(Clone, Copy)]
pub(super) enum AlgOp {
  Diff,
  Inter,
  Union,
}

#[derive(Clone, Copy)]
pub(super) enum Aggregate {
  Sum,
  Min,
  Max,
}

#[derive(Clone, Copy)]
pub(super) enum OutputKind<'a> {
  Collect { withscores: bool },
  Count { limit: u64 },
  Store { dest: &'a [u8] },
}

pub(super) struct ParsedArgs<'a, 'b> {
  pub(super) op: AlgOp,
  pub(super) output: OutputKind<'a>,
  pub(super) sources: &'a [CmdArg<'b>],
  pub(super) weights: Vec<f64>,
  pub(super) agg: Aggregate,
}

const fn numkeys_err(cmd: ZsetAlgCmd) -> Failure {
  Failure::Command(match cmd {
    ZsetAlgCmd::Zdiff => "ERR at least 1 input key is needed for 'zdiff' command",
    ZsetAlgCmd::ZdiffStore => "ERR at least 1 input key is needed for 'zdiffstore' command",
    ZsetAlgCmd::Zinter => "ERR at least 1 input key is needed for 'zinter' command",
    ZsetAlgCmd::ZinterCard => "ERR at least 1 input key is needed for 'zintercard' command",
    ZsetAlgCmd::ZinterStore => "ERR at least 1 input key is needed for 'zinterstore' command",
    ZsetAlgCmd::Zunion => "ERR at least 1 input key is needed for 'zunion' command",
    ZsetAlgCmd::ZunionStore => "ERR at least 1 input key is needed for 'zunionstore' command",
  })
}

pub(super) fn normalize_score(score: f64) -> f64 {
  if score == 0.0 { 0.0 } else { score }
}

pub(super) fn decode_score_val(raw: &[u8]) -> Result<f64> {
  let bytes: [u8; 8] = raw.try_into().map_err(|_| Failure::Storage)?;
  let score = f64::from_le_bytes(bytes);
  if score.is_nan() {
    return Err(Failure::Storage);
  }
  Ok(normalize_score(score))
}

pub(super) fn encode_score_val(score: f64) -> [u8; 8] {
  normalize_score(score).to_le_bytes()
}

pub(super) fn apply_weight(score: f64, weight: f64) -> f64 {
  let scaled = score * weight;
  // Valkey turns NaN produced by weighting (such as `0 * ±inf`) into 0.0.
  if scaled.is_nan() {
    0.0
  } else {
    normalize_score(scaled)
  }
}

pub(super) fn aggregate_score(acc: f64, val: f64, agg: Aggregate) -> f64 {
  let next = match agg {
    Aggregate::Sum => {
      let sum = acc + val;
      // `+inf + -inf` yields NaN, which Valkey canonicalizes to 0.0.
      if sum.is_nan() { 0.0 } else { sum }
    }
    Aggregate::Min => {
      if val < acc {
        val
      } else {
        acc
      }
    }
    Aggregate::Max => {
      if val > acc {
        val
      } else {
        acc
      }
    }
  };
  normalize_score(next)
}

pub(super) fn fold_weighted(weights: &[f64], raw_score: f64, agg: Aggregate) -> f64 {
  let Some((&first, rest)) = weights.split_first() else {
    return 0.0;
  };
  let mut acc = apply_weight(raw_score, first);
  for &weight in rest {
    acc = aggregate_score(acc, apply_weight(raw_score, weight), agg);
  }
  acc
}

pub(super) fn cmp_entry(a: &(Vec<u8>, f64), b: &(Vec<u8>, f64)) -> Ordering {
  normalize_score(a.1)
    .total_cmp(&normalize_score(b.1))
    .then_with(|| a.0.cmp(&b.0))
}

type SplitKeys<'a, 'b> = (&'a [CmdArg<'b>], &'a [CmdArg<'b>]);
type WeightedOpts = (Vec<f64>, Aggregate, bool);

fn split_numkeys<'a, 'b>(cmd: ZsetAlgCmd, args: &'a [CmdArg<'b>]) -> Result<SplitKeys<'a, 'b>> {
  let numkeys = number::<i64>(args.first().ok_or(SYNTAX)?.as_bytes())?;
  if numkeys <= 0 {
    return Err(numkeys_err(cmd));
  }
  let remaining = i64::try_from(args.len() - 1).map_err(|_| NUMKEYS_EXCEEDS_ARGS)?;
  if numkeys > remaining {
    return Err(NUMKEYS_EXCEEDS_ARGS);
  }
  let key_end = 1 + usize::try_from(numkeys).map_err(|_| NUMKEYS_EXCEEDS_ARGS)?;
  Ok((&args[1..key_end], &args[key_end..]))
}

fn parse_diff_opts(opts: &[CmdArg<'_>], allow_withscores: bool) -> Result<bool> {
  match opts {
    [] => Ok(false),
    [kw] if allow_withscores && kw.as_bytes().eq_ignore_ascii_case(b"WITHSCORES") => Ok(true),
    _ => Err(SYNTAX),
  }
}

fn parse_limit_opt(opts: &[CmdArg<'_>]) -> Result<u64> {
  match opts {
    [] => Ok(0),
    [kw, val] if kw.as_bytes().eq_ignore_ascii_case(b"LIMIT") => {
      let parsed = number::<i64>(val.as_bytes())?;
      if parsed < 0 {
        return Err(LIMIT_NEGATIVE);
      }
      u64::try_from(parsed).map_err(|_| LIMIT_NEGATIVE)
    }
    _ => Err(SYNTAX),
  }
}

fn parse_weighted_opts(
  numkeys: usize,
  opts: &[CmdArg<'_>],
  allow_withscores: bool,
) -> Result<WeightedOpts> {
  let mut weights = vec![1.0_f64; numkeys];
  let mut agg = Aggregate::Sum;
  let mut withscores = false;
  let mut idx = 0_usize;
  while let Some(arg) = opts.get(idx) {
    let kw = arg.as_bytes();
    if kw.eq_ignore_ascii_case(b"WEIGHTS") {
      idx += 1;
      let end = idx.checked_add(numkeys).ok_or(SYNTAX)?;
      let slice = opts.get(idx..end).ok_or(SYNTAX)?;
      for (slot, raw) in weights.iter_mut().zip(slice) {
        *slot = float(raw.as_bytes()).map_err(|_| WEIGHT_FLOAT)?;
      }
      idx = end;
    } else if kw.eq_ignore_ascii_case(b"AGGREGATE") {
      let val = opts.get(idx + 1).ok_or(SYNTAX)?.as_bytes();
      agg = if val.eq_ignore_ascii_case(b"SUM") {
        Aggregate::Sum
      } else if val.eq_ignore_ascii_case(b"MIN") {
        Aggregate::Min
      } else if val.eq_ignore_ascii_case(b"MAX") {
        Aggregate::Max
      } else {
        return Err(SYNTAX);
      };
      idx += 2;
    } else if allow_withscores && kw.eq_ignore_ascii_case(b"WITHSCORES") {
      withscores = true;
      idx += 1;
    } else {
      return Err(SYNTAX);
    }
  }
  Ok((weights, agg, withscores))
}

pub(super) fn parse_args<'a, 'b>(
  cmd: ZsetAlgCmd,
  args: &'a [CmdArg<'b>],
) -> Result<ParsedArgs<'a, 'b>> {
  let is_store = matches!(
    cmd,
    ZsetAlgCmd::ZdiffStore | ZsetAlgCmd::ZinterStore | ZsetAlgCmd::ZunionStore
  );
  let (dest, body) = if is_store {
    let Some((first, rest)) = args.split_first() else {
      return Err(SYNTAX);
    };
    (Some(first.as_bytes()), rest)
  } else {
    (None, args)
  };
  let (sources, opts) = split_numkeys(cmd, body)?;
  match cmd {
    ZsetAlgCmd::Zdiff | ZsetAlgCmd::ZdiffStore => {
      let withscores = parse_diff_opts(opts, !is_store)?;
      let output = match dest {
        Some(dest) => OutputKind::Store { dest },
        None => OutputKind::Collect { withscores },
      };
      Ok(ParsedArgs {
        op: AlgOp::Diff,
        output,
        sources,
        weights: Vec::new(),
        agg: Aggregate::Sum,
      })
    }
    ZsetAlgCmd::ZinterCard => {
      let limit = parse_limit_opt(opts)?;
      Ok(ParsedArgs {
        op: AlgOp::Inter,
        output: OutputKind::Count { limit },
        sources,
        weights: Vec::new(),
        agg: Aggregate::Sum,
      })
    }
    ZsetAlgCmd::Zinter | ZsetAlgCmd::ZinterStore | ZsetAlgCmd::Zunion | ZsetAlgCmd::ZunionStore => {
      let (weights, agg, withscores) = parse_weighted_opts(sources.len(), opts, !is_store)?;
      let op = if matches!(cmd, ZsetAlgCmd::Zinter | ZsetAlgCmd::ZinterStore) {
        AlgOp::Inter
      } else {
        AlgOp::Union
      };
      let output = match dest {
        Some(dest) => OutputKind::Store { dest },
        None => OutputKind::Collect { withscores },
      };
      Ok(ParsedArgs {
        op,
        output,
        sources,
        weights,
        agg,
      })
    }
  }
}

pub(super) fn check_access(
  access: &Access,
  output: OutputKind<'_>,
  sources: &[CmdArg<'_>],
) -> Result<()> {
  if let OutputKind::Store { dest } = output {
    access.check(dest, true)?;
  }
  for src in sources {
    access.check(src.as_bytes(), false)?;
  }
  Ok(())
}
