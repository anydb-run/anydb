//! Argument parsers for the 14 Valkey 9.2 stream consumer group commands in `VK3_34`.

use anydb_valkey_proto::CmdArg;
use anydb_valkey_repl::StreamId;

use super::{
  super::{Failure, Result, SYNTAX, number},
  codec::{ZERO_ID, parse_exact_id, parse_range_bound},
};

pub(super) const DEFAULT_AUTOCLAIM_COUNT: usize = 100;

const BAD_NUMIDS: Failure = Failure::Command("ERR numids must be greater than zero");
const BAD_AUTOCLAIM_IDLE: Failure =
  Failure::Command("ERR Invalid min-idle-time argument for XAUTOCLAIM");
const BAD_CLAIM_IDLE: Failure = Failure::Command("ERR Invalid min-idle-time argument for XCLAIM");
const BAD_AUTOCLAIM_COUNT: Failure = Failure::Command("ERR COUNT must be >= 1");
const BAD_CLAIM_IDLE_OPT: Failure = Failure::Command("ERR Invalid IDLE option argument for XCLAIM");
const BAD_CLAIM_TIME_OPT: Failure = Failure::Command("ERR Invalid TIME option argument for XCLAIM");
const BAD_CLAIM_RETRY_OPT: Failure = Failure::Command("ERR Invalid RETRYCOUNT argument for XCLAIM");
const BAD_PENDING_IDLE: Failure =
  Failure::Command("ERR Invalid min-idle-time argument for XPENDING");
const BAD_ENTRIES_READ: Failure = Failure::Command("ERR value for ENTRIESREAD can't be negative");

/// Dispatched command variants for the 14 Valkey 9.2 stream group commands.
#[derive(Clone, Copy)]
pub(in crate::storage) enum StreamGroupCmd {
  Xack,
  XackDel,
  XautoClaim,
  Xclaim,
  XgroupCreate,
  XgroupCreateConsumer,
  XgroupDelConsumer,
  XgroupDestroy,
  XgroupHelp,
  XgroupSetId,
  XinfoConsumers,
  XinfoGroups,
  XinfoHelp,
  Xpending,
}

/// Deletion reference policy accepted by `XACKDEL`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::storage) enum AckDelPolicy {
  KeepRef,
  DelRef,
  Acked,
}

/// Parsed `XACK` arguments.
pub(super) struct XackArgs<'a> {
  pub(super) group: &'a [u8],
  pub(super) ids: Vec<StreamId>,
}

/// Parsed `XACKDEL` arguments.
pub(super) struct XackDelArgs<'a> {
  pub(super) group: &'a [u8],
  pub(super) policy: AckDelPolicy,
  pub(super) ids: Vec<StreamId>,
}

/// Parsed `XAUTOCLAIM` arguments.
pub(super) struct XautoClaimArgs<'a> {
  pub(super) group: &'a [u8],
  pub(super) consumer: &'a [u8],
  pub(super) min_idle: u64,
  pub(super) start: StreamId,
  pub(super) count: usize,
  pub(super) justid: bool,
}

/// Explicit delivery-time override accepted by `XCLAIM`.
#[derive(Clone, Copy)]
pub(super) enum DeliveryTimeOpt {
  Now,
  Idle(u64),
  Time(u64),
}

/// Parsed `XCLAIM` arguments.
pub(super) struct XclaimArgs<'a> {
  pub(super) group: &'a [u8],
  pub(super) consumer: &'a [u8],
  pub(super) min_idle: u64,
  pub(super) ids: Vec<StreamId>,
  pub(super) time_opt: DeliveryTimeOpt,
  pub(super) retry_count: Option<u64>,
  pub(super) force: bool,
  pub(super) justid: bool,
  pub(super) last_id: Option<StreamId>,
}

/// Parsed `XGROUP CREATE` arguments.
pub(super) struct XgroupCreateArgs<'a> {
  pub(super) key: &'a [u8],
  pub(super) group: &'a [u8],
  pub(super) id_raw: &'a [u8],
  pub(super) mkstream: bool,
  pub(super) entries_read: Option<u64>,
}

/// Parsed `XGROUP SETID` arguments.
pub(super) struct XgroupSetIdArgs<'a> {
  pub(super) key: &'a [u8],
  pub(super) group: &'a [u8],
  pub(super) id_raw: &'a [u8],
  pub(super) entries_read: Option<u64>,
}

/// Parsed `XPENDING` range filter options.
pub(super) struct PendingRange<'a> {
  pub(super) min_idle: u64,
  pub(super) start: StreamId,
  pub(super) end: StreamId,
  pub(super) count: usize,
  pub(super) consumer: Option<&'a [u8]>,
}

/// Parsed `XPENDING` command form.
pub(super) enum XpendingForm<'a> {
  Summary,
  Empty,
  Range(PendingRange<'a>),
}

/// Parsed `XPENDING` arguments.
pub(super) struct XpendingArgs<'a> {
  pub(super) group: &'a [u8],
  pub(super) form: XpendingForm<'a>,
}

fn parse_non_neg_i64_clamp(raw: &[u8], err: Failure) -> Result<u64> {
  let Ok(val) = number::<i64>(raw) else {
    return Err(err);
  };
  if val < 0 { Ok(0) } else { Ok(val as u64) }
}

fn parse_non_neg_i64_strict(raw: &[u8], err: Failure) -> Result<u64> {
  let Ok(val) = number::<i64>(raw) else {
    return Err(err);
  };
  if val < 0 {
    return Err(err);
  }
  Ok(val as u64)
}

/// Parses `XACK <key> <group> <id>...`.
pub(super) fn parse_xack<'a>(args: &'a [CmdArg<'_>]) -> Result<XackArgs<'a>> {
  if args.len() < 3 {
    return Err(SYNTAX);
  }
  let group = args[1].as_bytes();
  let mut ids = Vec::with_capacity(args.len() - 2);
  for arg in &args[2..] {
    ids.push(parse_exact_id(arg.as_bytes())?);
  }
  Ok(XackArgs { group, ids })
}

/// Parses `XACKDEL <key> <group> [(KEEPREF | DELREF | ACKED)] IDS <numids> <id>...`.
pub(super) fn parse_xackdel<'a>(args: &'a [CmdArg<'_>]) -> Result<XackDelArgs<'a>> {
  if args.len() < 4 {
    return Err(SYNTAX);
  }
  let group = args[1].as_bytes();
  let mut idx = 2_usize;
  let policy = match args.get(idx).map(CmdArg::as_bytes) {
    Some(raw) if raw.eq_ignore_ascii_case(b"KEEPREF") => {
      idx += 1;
      AckDelPolicy::KeepRef
    }
    Some(raw) if raw.eq_ignore_ascii_case(b"DELREF") => {
      idx += 1;
      AckDelPolicy::DelRef
    }
    Some(raw) if raw.eq_ignore_ascii_case(b"ACKED") => {
      idx += 1;
      AckDelPolicy::Acked
    }
    _ => AckDelPolicy::KeepRef,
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
  Ok(XackDelArgs { group, policy, ids })
}

/// Parses `XAUTOCLAIM <key> <group> <consumer> <min-idle-time> <start> [COUNT <count>] [JUSTID]`.
pub(super) fn parse_xautoclaim<'a>(args: &'a [CmdArg<'_>]) -> Result<XautoClaimArgs<'a>> {
  if args.len() < 5 {
    return Err(SYNTAX);
  }
  let group = args[1].as_bytes();
  let consumer = args[2].as_bytes();
  let min_idle = parse_non_neg_i64_clamp(args[3].as_bytes(), BAD_AUTOCLAIM_IDLE)?;
  let start_raw = args[4].as_bytes();
  let start = if start_raw == b"-" {
    ZERO_ID
  } else {
    parse_exact_id(start_raw)?
  };
  let mut count = DEFAULT_AUTOCLAIM_COUNT;
  let mut count_seen = false;
  let mut justid = false;
  let mut idx = 5_usize;
  while idx < args.len() {
    let opt = args[idx].as_bytes();
    if !count_seen && opt.eq_ignore_ascii_case(b"COUNT") {
      let raw = args.get(idx + 1).ok_or(SYNTAX)?.as_bytes();
      let val = number::<i64>(raw).map_err(|_| BAD_AUTOCLAIM_COUNT)?;
      if val < 1 {
        return Err(BAD_AUTOCLAIM_COUNT);
      }
      count = usize::try_from(val).map_err(|_| BAD_AUTOCLAIM_COUNT)?;
      count_seen = true;
      idx += 2;
    } else if !justid && opt.eq_ignore_ascii_case(b"JUSTID") {
      justid = true;
      idx += 1;
    } else {
      return Err(SYNTAX);
    }
  }
  Ok(XautoClaimArgs {
    group,
    consumer,
    min_idle,
    start,
    count,
    justid,
  })
}

fn is_xclaim_option(raw: &[u8]) -> bool {
  raw.eq_ignore_ascii_case(b"IDLE")
    || raw.eq_ignore_ascii_case(b"TIME")
    || raw.eq_ignore_ascii_case(b"RETRYCOUNT")
    || raw.eq_ignore_ascii_case(b"FORCE")
    || raw.eq_ignore_ascii_case(b"JUSTID")
    || raw.eq_ignore_ascii_case(b"LASTID")
}

/// Parses `XCLAIM` arguments including optional trailing flags.
pub(super) fn parse_xclaim<'a>(args: &'a [CmdArg<'_>]) -> Result<XclaimArgs<'a>> {
  if args.len() < 5 {
    return Err(SYNTAX);
  }
  let group = args[1].as_bytes();
  let consumer = args[2].as_bytes();
  let min_idle = parse_non_neg_i64_clamp(args[3].as_bytes(), BAD_CLAIM_IDLE)?;
  let mut idx = 4_usize;
  let mut ids = Vec::new();
  while idx < args.len() {
    let raw = args[idx].as_bytes();
    if is_xclaim_option(raw) {
      break;
    }
    ids.push(parse_exact_id(raw)?);
    idx += 1;
  }
  if ids.is_empty() {
    return Err(SYNTAX);
  }
  let mut time_opt = DeliveryTimeOpt::Now;
  let mut retry_count = None;
  let mut force = false;
  let mut justid = false;
  let mut last_id = None;
  while idx < args.len() {
    let opt = args[idx].as_bytes();
    if opt.eq_ignore_ascii_case(b"IDLE") {
      let raw = args.get(idx + 1).ok_or(SYNTAX)?.as_bytes();
      time_opt = DeliveryTimeOpt::Idle(parse_non_neg_i64_strict(raw, BAD_CLAIM_IDLE_OPT)?);
      idx += 2;
    } else if opt.eq_ignore_ascii_case(b"TIME") {
      let raw = args.get(idx + 1).ok_or(SYNTAX)?.as_bytes();
      time_opt = DeliveryTimeOpt::Time(parse_non_neg_i64_strict(raw, BAD_CLAIM_TIME_OPT)?);
      idx += 2;
    } else if opt.eq_ignore_ascii_case(b"RETRYCOUNT") {
      let raw = args.get(idx + 1).ok_or(SYNTAX)?.as_bytes();
      retry_count = Some(parse_non_neg_i64_strict(raw, BAD_CLAIM_RETRY_OPT)?);
      idx += 2;
    } else if opt.eq_ignore_ascii_case(b"FORCE") {
      force = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"JUSTID") {
      justid = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"LASTID") {
      let raw = args.get(idx + 1).ok_or(SYNTAX)?.as_bytes();
      last_id = Some(parse_exact_id(raw)?);
      idx += 2;
    } else {
      return Err(SYNTAX);
    }
  }
  Ok(XclaimArgs {
    group,
    consumer,
    min_idle,
    ids,
    time_opt,
    retry_count,
    force,
    justid,
    last_id,
  })
}

/// Parses `XGROUP CREATE <key> <group> (<id> | $) [MKSTREAM] [ENTRIESREAD <n>]`.
pub(super) fn parse_xgroup_create<'a>(args: &'a [CmdArg<'_>]) -> Result<XgroupCreateArgs<'a>> {
  if args.len() < 4 {
    return Err(SYNTAX);
  }
  let key = args[1].as_bytes();
  let group = args[2].as_bytes();
  let id_raw = args[3].as_bytes();
  let mut mkstream = false;
  let mut entries_read = None;
  let mut idx = 4_usize;
  while idx < args.len() {
    let opt = args[idx].as_bytes();
    if opt.eq_ignore_ascii_case(b"MKSTREAM") {
      mkstream = true;
      idx += 1;
    } else if entries_read.is_none() && opt.eq_ignore_ascii_case(b"ENTRIESREAD") {
      let raw = args.get(idx + 1).ok_or(SYNTAX)?.as_bytes();
      entries_read = Some(parse_non_neg_i64_strict(raw, BAD_ENTRIES_READ)?);
      idx += 2;
    } else {
      return Err(SYNTAX);
    }
  }
  Ok(XgroupCreateArgs {
    key,
    group,
    id_raw,
    mkstream,
    entries_read,
  })
}

/// Parses `XGROUP SETID <key> <group> (<id> | $) [ENTRIESREAD <n>]`.
pub(super) fn parse_xgroup_setid<'a>(args: &'a [CmdArg<'_>]) -> Result<XgroupSetIdArgs<'a>> {
  if args.len() < 4 {
    return Err(SYNTAX);
  }
  let key = args[1].as_bytes();
  let group = args[2].as_bytes();
  let id_raw = args[3].as_bytes();
  let mut entries_read = None;
  let mut idx = 4_usize;
  while idx < args.len() {
    let opt = args[idx].as_bytes();
    if entries_read.is_none() && opt.eq_ignore_ascii_case(b"ENTRIESREAD") {
      let raw = args.get(idx + 1).ok_or(SYNTAX)?.as_bytes();
      entries_read = Some(parse_non_neg_i64_strict(raw, BAD_ENTRIES_READ)?);
      idx += 2;
    } else {
      return Err(SYNTAX);
    }
  }
  Ok(XgroupSetIdArgs {
    key,
    group,
    id_raw,
    entries_read,
  })
}

/// Parses `XPENDING <key> <group> [[IDLE <ms>] <start> <end> <count> [<consumer>]]`.
pub(super) fn parse_xpending<'a>(args: &'a [CmdArg<'_>]) -> Result<XpendingArgs<'a>> {
  if args.len() < 2 {
    return Err(SYNTAX);
  }
  let group = args[1].as_bytes();
  if args.len() == 2 {
    return Ok(XpendingArgs {
      group,
      form: XpendingForm::Summary,
    });
  }
  let mut idx = 2_usize;
  let min_idle = if args[idx].as_bytes().eq_ignore_ascii_case(b"IDLE") {
    let raw = args.get(idx + 1).ok_or(SYNTAX)?.as_bytes();
    let val = parse_non_neg_i64_clamp(raw, BAD_PENDING_IDLE)?;
    idx += 2;
    val
  } else {
    0
  };
  let start_raw = args.get(idx).ok_or(SYNTAX)?.as_bytes();
  let end_raw = args.get(idx + 1).ok_or(SYNTAX)?.as_bytes();
  let count_raw = args.get(idx + 2).ok_or(SYNTAX)?.as_bytes();
  let consumer = match args.len() - idx {
    3 => None,
    4 => Some(args[idx + 3].as_bytes()),
    _ => return Err(SYNTAX),
  };
  let count_val = number::<i64>(count_raw)?;
  let start = parse_range_bound(start_raw, false)?;
  let end = parse_range_bound(end_raw, true)?;
  let (Some(start), Some(end)) = (start, end) else {
    return Ok(XpendingArgs {
      group,
      form: XpendingForm::Empty,
    });
  };
  let count = if count_val <= 0 {
    return Ok(XpendingArgs {
      group,
      form: XpendingForm::Empty,
    });
  } else {
    usize::try_from(count_val).unwrap_or(usize::MAX)
  };
  if start > end {
    return Ok(XpendingArgs {
      group,
      form: XpendingForm::Empty,
    });
  }
  Ok(XpendingArgs {
    group,
    form: XpendingForm::Range(PendingRange {
      min_idle,
      start,
      end,
      count,
      consumer,
    }),
  })
}
