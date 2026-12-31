//! Argument parsers for the 9 Valkey 9.2 stream commands in `VK3_33`.

use anydb_valkey_proto::CmdArg;
use anydb_valkey_repl::StreamId;

use super::{
  super::{Failure, INTEGER, Result, SYNTAX, number},
  codec::{AddId, parse_add_id, parse_exact_id, parse_range_bound},
};

pub(super) const DEFAULT_XINFO_COUNT: usize = 10;
const BAD_LIMIT: Failure = Failure::Command("ERR The LIMIT argument must be >= 0.");
const BAD_NUMIDS: Failure = Failure::Command("ERR numids must be greater than zero");
const BAD_ENTRIES_ADDED: Failure = Failure::Command("ERR entries_added must be positive");
const BAD_XINFO_COUNT: Failure = Failure::Command("ERR COUNT must be non-negative");

/// Dispatched command variants for the 9 Valkey 9.2 stream commands.
#[derive(Clone, Copy)]
pub(in crate::storage) enum StreamCmd {
  Xadd,
  Xdel,
  Xdelex,
  Xlen,
  Xrange,
  XrevRange,
  XsetId,
  Xtrim,
  XinfoStream,
}

/// Trimming boundary strategy shared by `XADD` and `XTRIM`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum TrimStrategy {
  MaxLen(u64),
  MinId(StreamId),
}

/// Parsed trimming clause (`(MAXLEN | MINID) [(= | ~)] <threshold> [LIMIT <count>]`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct TrimOpts {
  pub(super) strategy: TrimStrategy,
  pub(super) approx: bool,
  pub(super) limit: u64,
}

/// Deletion reference policy accepted by `XDELEX`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DelPolicy {
  KeepRef,
  DelRef,
  Acked,
}

/// Parsed `XADD` arguments (excluding the leading key argument).
pub(super) struct XaddArgs<'a, 'b> {
  pub(super) nomkstream: bool,
  pub(super) trim: Option<TrimOpts>,
  pub(super) id: AddId,
  pub(super) pairs: &'a [CmdArg<'b>],
}

/// Parsed `XDELEX` arguments (excluding the leading key argument).
pub(super) struct XdelexArgs {
  pub(super) policy: DelPolicy,
  pub(super) ids: Vec<StreamId>,
}

/// Parsed inclusive range arguments for `XRANGE` and `XREVRANGE`.
pub(super) struct RangeArgs {
  pub(super) start: StreamId,
  pub(super) end: StreamId,
  pub(super) count: Option<usize>,
}

/// Parsed `XSETID` arguments (excluding the leading key argument).
pub(super) struct XsetIdArgs {
  pub(super) last_id: StreamId,
  pub(super) entries_added: Option<u64>,
  pub(super) max_deleted_id: Option<StreamId>,
}

/// Parsed `XINFO STREAM` options.
#[derive(Clone, Copy)]
pub(super) struct XinfoStreamOpts<'a> {
  pub(super) key: &'a [u8],
  pub(super) full: bool,
  pub(super) count: usize,
}

fn parse_trim_clause(args: &[CmdArg<'_>], idx: &mut usize) -> Result<TrimOpts> {
  let kw = args.get(*idx).ok_or(SYNTAX)?.as_bytes();
  let is_maxlen = if kw.eq_ignore_ascii_case(b"MAXLEN") {
    true
  } else if kw.eq_ignore_ascii_case(b"MINID") {
    false
  } else {
    return Err(SYNTAX);
  };
  *idx += 1;
  let approx = match args.get(*idx).map(CmdArg::as_bytes) {
    Some(b"~") => {
      *idx += 1;
      true
    }
    Some(b"=") => {
      *idx += 1;
      false
    }
    _ => false,
  };
  let threshold = args.get(*idx).ok_or(SYNTAX)?.as_bytes();
  *idx += 1;
  let strategy = if is_maxlen {
    let val = number::<i64>(threshold)?;
    let cap = if val < 0 {
      0
    } else {
      u64::try_from(val).map_err(|_| INTEGER)?
    };
    TrimStrategy::MaxLen(cap)
  } else {
    TrimStrategy::MinId(parse_exact_id(threshold)?)
  };
  let limit = if args
    .get(*idx)
    .is_some_and(|a| a.as_bytes().eq_ignore_ascii_case(b"LIMIT"))
  {
    if !approx {
      return Err(SYNTAX);
    }
    *idx += 1;
    let raw = args.get(*idx).ok_or(SYNTAX)?.as_bytes();
    *idx += 1;
    let val = number::<i64>(raw)?;
    if val < 0 {
      return Err(BAD_LIMIT);
    }
    u64::try_from(val).map_err(|_| INTEGER)?
  } else {
    0
  };
  Ok(TrimOpts {
    strategy,
    approx,
    limit,
  })
}

/// Parses `XADD` arguments following the key.
pub(super) fn parse_xadd<'a, 'b>(args: &'a [CmdArg<'b>]) -> Result<XaddArgs<'a, 'b>> {
  let mut idx = 1_usize;
  let nomkstream = if args
    .get(idx)
    .is_some_and(|a| a.as_bytes().eq_ignore_ascii_case(b"NOMKSTREAM"))
  {
    idx += 1;
    true
  } else {
    false
  };
  let trim = if args.get(idx).is_some_and(|a| {
    let raw = a.as_bytes();
    raw.eq_ignore_ascii_case(b"MAXLEN") || raw.eq_ignore_ascii_case(b"MINID")
  }) {
    Some(parse_trim_clause(args, &mut idx)?)
  } else {
    None
  };
  let id_raw = args.get(idx).ok_or(SYNTAX)?.as_bytes();
  idx += 1;
  let id = parse_add_id(id_raw)?;
  let pairs = args.get(idx..).ok_or(SYNTAX)?;
  if pairs.len() < 2 || !pairs.len().is_multiple_of(2) {
    return Err(SYNTAX);
  }
  Ok(XaddArgs {
    nomkstream,
    trim,
    id,
    pairs,
  })
}

/// Parses `XTRIM` arguments following the key.
pub(super) fn parse_xtrim(args: &[CmdArg<'_>]) -> Result<TrimOpts> {
  let mut idx = 1_usize;
  let trim = parse_trim_clause(args, &mut idx)?;
  if idx != args.len() {
    return Err(SYNTAX);
  }
  Ok(trim)
}

/// Parses `XDEL` entry id list following the key.
pub(super) fn parse_xdel(args: &[CmdArg<'_>]) -> Result<Vec<StreamId>> {
  if args.len() < 2 {
    return Err(SYNTAX);
  }
  let mut ids = Vec::with_capacity(args.len() - 1);
  for arg in &args[1..] {
    ids.push(parse_exact_id(arg.as_bytes())?);
  }
  Ok(ids)
}

/// Parses `XDELEX` optional policy and `IDS <numids> <id>...` clause.
pub(super) fn parse_xdelex(args: &[CmdArg<'_>]) -> Result<XdelexArgs> {
  let mut idx = 1_usize;
  let policy = match args.get(idx).map(CmdArg::as_bytes) {
    Some(raw) if raw.eq_ignore_ascii_case(b"KEEPREF") => {
      idx += 1;
      DelPolicy::KeepRef
    }
    Some(raw) if raw.eq_ignore_ascii_case(b"DELREF") => {
      idx += 1;
      DelPolicy::DelRef
    }
    Some(raw) if raw.eq_ignore_ascii_case(b"ACKED") => {
      idx += 1;
      DelPolicy::Acked
    }
    _ => DelPolicy::KeepRef,
  };
  let kw = args.get(idx).ok_or(SYNTAX)?.as_bytes();
  if !kw.eq_ignore_ascii_case(b"IDS") {
    return Err(SYNTAX);
  }
  idx += 1;
  let num_raw = args.get(idx).ok_or(SYNTAX)?.as_bytes();
  idx += 1;
  let numids = number::<i64>(num_raw)?;
  if numids <= 0 {
    return Err(BAD_NUMIDS);
  }
  let expected = usize::try_from(numids).map_err(|_| BAD_NUMIDS)?;
  let rest = args.get(idx..).ok_or(SYNTAX)?;
  if rest.len() != expected {
    return Err(SYNTAX);
  }
  let mut ids = Vec::with_capacity(expected);
  for arg in rest {
    ids.push(parse_exact_id(arg.as_bytes())?);
  }
  Ok(XdelexArgs { policy, ids })
}

/// Parses `XRANGE` or `XREVRANGE` bounds and optional `COUNT`.
///
/// Returns `Ok(None)` when the syntax is valid but the resulting range is empty.
pub(super) fn parse_range(args: &[CmdArg<'_>], reverse: bool) -> Result<Option<RangeArgs>> {
  if args.len() != 3 && args.len() != 5 {
    return Err(SYNTAX);
  }
  let count = if args.len() == 5 {
    if !args[3].as_bytes().eq_ignore_ascii_case(b"COUNT") {
      return Err(SYNTAX);
    }
    let val = number::<i64>(args[4].as_bytes())?;
    if val < 0 {
      Some(0)
    } else {
      usize::try_from(val).ok()
    }
  } else {
    None
  };
  let (start_raw, end_raw) = if reverse {
    (args[2].as_bytes(), args[1].as_bytes())
  } else {
    (args[1].as_bytes(), args[2].as_bytes())
  };
  let start = parse_range_bound(start_raw, false)?;
  let end = parse_range_bound(end_raw, true)?;
  let (Some(start), Some(end)) = (start, end) else {
    return Ok(None);
  };
  if start > end || count == Some(0) {
    return Ok(None);
  }
  Ok(Some(RangeArgs { start, end, count }))
}

/// Parses `XSETID` last id and optional `ENTRIESADDED` / `MAXDELETEDID` options.
pub(super) fn parse_xsetid(args: &[CmdArg<'_>]) -> Result<XsetIdArgs> {
  let last_raw = args.get(1).ok_or(SYNTAX)?.as_bytes();
  let last_id = parse_exact_id(last_raw)?;
  let mut entries_added = None;
  let mut max_deleted_id = None;
  let mut idx = 2_usize;
  while idx < args.len() {
    let opt = args[idx].as_bytes();
    if entries_added.is_none() && opt.eq_ignore_ascii_case(b"ENTRIESADDED") {
      let raw = args.get(idx + 1).ok_or(SYNTAX)?.as_bytes();
      let val = number::<i64>(raw)?;
      if val < 0 {
        return Err(BAD_ENTRIES_ADDED);
      }
      entries_added = Some(u64::try_from(val).map_err(|_| INTEGER)?);
      idx += 2;
    } else if max_deleted_id.is_none() && opt.eq_ignore_ascii_case(b"MAXDELETEDID") {
      let raw = args.get(idx + 1).ok_or(SYNTAX)?.as_bytes();
      max_deleted_id = Some(parse_exact_id(raw)?);
      idx += 2;
    } else {
      return Err(SYNTAX);
    }
  }
  Ok(XsetIdArgs {
    last_id,
    entries_added,
    max_deleted_id,
  })
}

/// Parses `XINFO STREAM <key> [FULL [COUNT <count>]]`.
pub(super) fn parse_xinfo_stream<'a>(args: &'a [CmdArg<'_>]) -> Result<XinfoStreamOpts<'a>> {
  let sub = args.first().ok_or(SYNTAX)?.as_bytes();
  if !sub.eq_ignore_ascii_case(b"STREAM") {
    return Err(SYNTAX);
  }
  let key = args.get(1).ok_or(SYNTAX)?.as_bytes();
  match args.get(2..).ok_or(SYNTAX)? {
    [] => Ok(XinfoStreamOpts {
      key,
      full: false,
      count: DEFAULT_XINFO_COUNT,
    }),
    [flag] if flag.as_bytes().eq_ignore_ascii_case(b"FULL") => Ok(XinfoStreamOpts {
      key,
      full: true,
      count: DEFAULT_XINFO_COUNT,
    }),
    [flag, kw, raw]
      if flag.as_bytes().eq_ignore_ascii_case(b"FULL")
        && kw.as_bytes().eq_ignore_ascii_case(b"COUNT") =>
    {
      let val = number::<i64>(raw.as_bytes())?;
      if val < 0 {
        return Err(BAD_XINFO_COUNT);
      }
      Ok(XinfoStreamOpts {
        key,
        full: true,
        count: usize::try_from(val).map_err(|_| INTEGER)?,
      })
    }
    _ => Err(SYNTAX),
  }
}
