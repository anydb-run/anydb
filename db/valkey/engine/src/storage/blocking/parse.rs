//! Pure argument parsing and validation for blocking list/zset commands and `CLIENT UNBLOCK`.

use core::time::Duration;

use anydb_valkey_proto::CmdArg;

use super::{BlockTarget, BlockingCmd, UnblockMode};
use crate::{
  Failure, Result,
  storage::{SYNTAX, number},
};

const TIMEOUT_FLOAT: Failure = Failure::Command("ERR timeout is not a float or out of range");
const TIMEOUT_NEGATIVE: Failure = Failure::Command("ERR timeout is negative");
pub(super) const TIMEOUT_RANGE: Failure = Failure::Command("ERR timeout is out of range");
const NUMKEYS_POSITIVE: Failure = Failure::Command("ERR numkeys should be greater than 0");
const NUMKEYS_EXCEEDS_ARGS: Failure =
  Failure::Command("ERR Number of keys can't be greater than number of args");
const COUNT_POSITIVE: Failure = Failure::Command("ERR count should be greater than 0");

/// Largest IEEE 754 `f64` strictly <= `i64::MAX / 1000` (`9_223_372_036_854_775`).
///
/// The literal `9_223_372_036_854_775.0` rounds up to `9_223_372_036_854_776.0`
/// in binary64 (ULP = 2.0 at this magnitude), exceeding `i64::MAX / 1000`.
const MAX_TIMEOUT_SECS: f64 = 9_223_372_036_854_774.0;

/// Validated wait duration parsed from a blocking command timeout argument.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlockTimeout {
  /// Zero timeout: wait until woken, unblocked, or disconnected.
  Infinite,
  /// Strictly positive finite wait duration (clamped above zero).
  After(Duration),
}

/// Source and destination ends for `BLMOVE` and `BRPOPLPUSH`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MoveDir {
  /// Pop from the head (`LEFT`) when `true`, tail (`RIGHT`) when `false`.
  pub from_left: bool,
  /// Push to the head (`LEFT`) when `true`, tail (`RIGHT`) when `false`.
  pub to_left: bool,
}

/// Decoded shape and borrowed arguments of one blocking command.
#[derive(Clone, Copy, Debug)]
pub enum ParsedBlocking<'a, 'b> {
  /// `BLMOVE` or `BRPOPLPUSH`.
  ListMove {
    src: &'a CmdArg<'b>,
    dst: &'a CmdArg<'b>,
    dir: MoveDir,
    timeout: BlockTimeout,
  },
  /// `BLMPOP`.
  ListMpop {
    keys: &'a [CmdArg<'b>],
    left: bool,
    count: u64,
    timeout: BlockTimeout,
  },
  /// `BLPOP` or `BRPOP`.
  ListPop {
    keys: &'a [CmdArg<'b>],
    left: bool,
    timeout: BlockTimeout,
  },
  /// `BZMPOP`.
  ZsetMpop {
    keys: &'a [CmdArg<'b>],
    reverse: bool,
    count: u64,
    timeout: BlockTimeout,
  },
  /// `BZPOPMIN` or `BZPOPMAX`.
  ZsetPop {
    keys: &'a [CmdArg<'b>],
    reverse: bool,
    timeout: BlockTimeout,
  },
}

impl<'a, 'b> ParsedBlocking<'a, 'b> {
  /// Returns the validated timeout for this blocking command.
  #[must_use]
  pub const fn timeout(&self) -> BlockTimeout {
    match self {
      Self::ListMove { timeout, .. }
      | Self::ListMpop { timeout, .. }
      | Self::ListPop { timeout, .. }
      | Self::ZsetMpop { timeout, .. }
      | Self::ZsetPop { timeout, .. } => *timeout,
    }
  }

  /// Returns the target collection queue type for this command.
  #[must_use]
  pub const fn target(&self) -> BlockTarget {
    match self {
      Self::ListMove { .. } | Self::ListMpop { .. } | Self::ListPop { .. } => BlockTarget::List,
      Self::ZsetMpop { .. } | Self::ZsetPop { .. } => BlockTarget::Zset,
    }
  }

  /// Returns the timeout reply shape specified by Valkey 9.2.2.
  ///
  /// `BLMOVE` and `BRPOPLPUSH` return null (`$-1` in RESP2, `_` in RESP3),
  /// while the multi-key pop commands return null array (`*-1` in RESP2, `_` in RESP3).
  #[must_use]
  pub const fn is_single_move(&self) -> bool {
    matches!(self, Self::ListMove { .. })
  }

  /// Collects every key that must be authorized for write access before execution.
  pub fn auth_keys(&self) -> Vec<&[u8]> {
    match self {
      Self::ListMove { src, dst, .. } => vec![src.as_bytes(), dst.as_bytes()],
      Self::ListMpop { keys, .. }
      | Self::ListPop { keys, .. }
      | Self::ZsetMpop { keys, .. }
      | Self::ZsetPop { keys, .. } => keys.iter().map(CmdArg::as_bytes).collect(),
    }
  }

  /// Collects every key that can unblock this waiter when pushed to.
  ///
  /// For `BLMOVE` and `BRPOPLPUSH` only `source` is watched; pushes to
  /// `destination` never satisfy the wait condition.
  pub fn wait_keys(&self) -> Vec<&[u8]> {
    match self {
      Self::ListMove { src, .. } => vec![src.as_bytes()],
      Self::ListMpop { keys, .. }
      | Self::ListPop { keys, .. }
      | Self::ZsetMpop { keys, .. }
      | Self::ZsetPop { keys, .. } => keys.iter().map(CmdArg::as_bytes).collect(),
    }
  }
}

/// Validated arguments of `CLIENT UNBLOCK <client-id> [TIMEOUT | ERROR]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ParsedUnblock {
  /// Positive client id to unblock, or `None` when the integer was `<= 0`.
  pub client_id: Option<u64>,
  /// Unblock mode (`TIMEOUT` when omitted).
  pub mode: UnblockMode,
}

/// Parses a blocking timeout argument in seconds using Valkey 9.2.2 error semantics.
pub fn parse_block_timeout(raw: &[u8]) -> Result<BlockTimeout> {
  if raw.is_empty() {
    return Err(TIMEOUT_FLOAT);
  }
  let text = str::from_utf8(raw).map_err(|_| TIMEOUT_FLOAT)?;
  if text.trim() != text {
    return Err(TIMEOUT_FLOAT);
  }
  let value = text.parse::<f64>().map_err(|_| TIMEOUT_FLOAT)?;
  if value.is_nan() {
    return Err(TIMEOUT_FLOAT);
  }
  if !value.is_finite() {
    return Err(TIMEOUT_RANGE);
  }
  if value < 0.0 {
    return Err(TIMEOUT_NEGATIVE);
  }
  if value == 0.0 {
    return Ok(BlockTimeout::Infinite);
  }
  if value > MAX_TIMEOUT_SECS {
    return Err(TIMEOUT_RANGE);
  }
  let dur = Duration::try_from_secs_f64(value).map_err(|_| TIMEOUT_RANGE)?;
  // Keep sub-nanosecond positive timeouts finite so they never become infinite waits.
  Ok(BlockTimeout::After(if dur.is_zero() {
    Duration::from_nanos(1)
  } else {
    dur
  }))
}

fn parse_list_dir(raw: &[u8]) -> Result<bool> {
  if raw.eq_ignore_ascii_case(b"LEFT") {
    Ok(true)
  } else if raw.eq_ignore_ascii_case(b"RIGHT") {
    Ok(false)
  } else {
    Err(SYNTAX)
  }
}

fn parse_zset_dir(raw: &[u8]) -> Result<bool> {
  if raw.eq_ignore_ascii_case(b"MIN") {
    Ok(false)
  } else if raw.eq_ignore_ascii_case(b"MAX") {
    Ok(true)
  } else {
    Err(SYNTAX)
  }
}

struct MpopParsed<'a, 'b> {
  timeout: BlockTimeout,
  keys: &'a [CmdArg<'b>],
  flag: bool,
  count: u64,
}

fn parse_mpop<'a, 'b>(args: &'a [CmdArg<'b>], is_zset: bool) -> Result<MpopParsed<'a, 'b>> {
  if args.len() < 4 {
    return Err(SYNTAX);
  }
  let timeout = parse_block_timeout(args[0].as_bytes())?;
  let numkeys = number::<i64>(args[1].as_bytes())?;
  if numkeys <= 0 {
    return Err(NUMKEYS_POSITIVE);
  }
  let remaining = i64::try_from(args.len().saturating_sub(2)).map_err(|_| NUMKEYS_EXCEEDS_ARGS)?;
  if numkeys > remaining {
    return Err(NUMKEYS_EXCEEDS_ARGS);
  }
  let numkeys_usize = usize::try_from(numkeys).map_err(|_| NUMKEYS_EXCEEDS_ARGS)?;
  let key_end = 2_usize.checked_add(numkeys_usize).ok_or(SYNTAX)?;
  let dir_raw = args.get(key_end).ok_or(SYNTAX)?.as_bytes();
  let flag = if is_zset {
    parse_zset_dir(dir_raw)?
  } else {
    parse_list_dir(dir_raw)?
  };
  let count = match &args[key_end + 1..] {
    [] => 1_u64,
    [opt, val] if opt.as_bytes().eq_ignore_ascii_case(b"COUNT") => {
      let parsed = number::<i64>(val.as_bytes())?;
      if parsed <= 0 {
        return Err(COUNT_POSITIVE);
      }
      u64::try_from(parsed).map_err(|_| COUNT_POSITIVE)?
    }
    _ => return Err(SYNTAX),
  };
  Ok(MpopParsed {
    timeout,
    keys: &args[2..key_end],
    flag,
    count,
  })
}

fn parse_key_list_timeout<'a, 'b>(
  args: &'a [CmdArg<'b>],
) -> Result<(&'a [CmdArg<'b>], BlockTimeout)> {
  if args.len() < 2 {
    return Err(SYNTAX);
  }
  let split = args.len() - 1;
  let timeout = parse_block_timeout(args[split].as_bytes())?;
  Ok((&args[..split], timeout))
}

/// Parses arguments for any of the eight blocking list or sorted-set commands.
///
/// `args` excludes the command name token.
pub fn parse_blocking<'a, 'b>(
  cmd: BlockingCmd,
  args: &'a [CmdArg<'b>],
) -> Result<ParsedBlocking<'a, 'b>> {
  match cmd {
    BlockingCmd::Blmove => {
      let [src, dst, from, to, timeout_arg] = args else {
        return Err(SYNTAX);
      };
      let dir = MoveDir {
        from_left: parse_list_dir(from.as_bytes())?,
        to_left: parse_list_dir(to.as_bytes())?,
      };
      let timeout = parse_block_timeout(timeout_arg.as_bytes())?;
      Ok(ParsedBlocking::ListMove {
        src,
        dst,
        dir,
        timeout,
      })
    }
    BlockingCmd::Brpoplpush => {
      let [src, dst, timeout_arg] = args else {
        return Err(SYNTAX);
      };
      let timeout = parse_block_timeout(timeout_arg.as_bytes())?;
      Ok(ParsedBlocking::ListMove {
        src,
        dst,
        dir: MoveDir {
          from_left: false,
          to_left: true,
        },
        timeout,
      })
    }
    BlockingCmd::Blmpop => {
      let parsed = parse_mpop(args, false)?;
      Ok(ParsedBlocking::ListMpop {
        keys: parsed.keys,
        left: parsed.flag,
        count: parsed.count,
        timeout: parsed.timeout,
      })
    }
    BlockingCmd::Bzmpop => {
      let parsed = parse_mpop(args, true)?;
      Ok(ParsedBlocking::ZsetMpop {
        keys: parsed.keys,
        reverse: parsed.flag,
        count: parsed.count,
        timeout: parsed.timeout,
      })
    }
    BlockingCmd::Blpop | BlockingCmd::Brpop => {
      let (keys, timeout) = parse_key_list_timeout(args)?;
      Ok(ParsedBlocking::ListPop {
        keys,
        left: matches!(cmd, BlockingCmd::Blpop),
        timeout,
      })
    }
    BlockingCmd::Bzpopmin | BlockingCmd::Bzpopmax => {
      let (keys, timeout) = parse_key_list_timeout(args)?;
      Ok(ParsedBlocking::ZsetPop {
        keys,
        reverse: matches!(cmd, BlockingCmd::Bzpopmax),
        timeout,
      })
    }
    BlockingCmd::ClientUnblock => Err(SYNTAX),
  }
}

/// Parses arguments for `CLIENT UNBLOCK <client-id> [(TIMEOUT | ERROR)]`.
///
/// `args` excludes both `CLIENT` and `UNBLOCK`.
pub fn parse_client_unblock(args: &[CmdArg<'_>]) -> Result<ParsedUnblock> {
  let (id_raw, mode_raw) = match args {
    [id] => (id.as_bytes(), None),
    [id, mode] => (id.as_bytes(), Some(mode.as_bytes())),
    _ => return Err(SYNTAX),
  };
  let id_val = number::<i64>(id_raw)?;
  let client_id = (id_val > 0).then_some(id_val as u64);
  let mode = match mode_raw {
    None => UnblockMode::Timeout,
    Some(raw) if raw.eq_ignore_ascii_case(b"TIMEOUT") => UnblockMode::Timeout,
    Some(raw) if raw.eq_ignore_ascii_case(b"ERROR") => UnblockMode::Error,
    Some(_) => return Err(SYNTAX),
  };
  Ok(ParsedUnblock { client_id, mode })
}
