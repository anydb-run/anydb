//! Relative/absolute expiry writes, expiry queries and shared expiry option parsing.
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;

use super::{
  Batch, Failure, INTEGER, Result, SYNTAX, SplitValue, expire_index::IndexTarget, key, number,
  pack_tag, split,
};

const NX: u8 = 1;
const XX: u8 = 2;
const GT: u8 = 4;
const LT: u8 = 8;

const MIN_SECS: i64 = i64::MIN / 1000;
const MAX_SECS: i64 = i64::MAX / 1000;

const NX_CONFLICT: Failure =
  Failure::Command("ERR NX and XX, GT or LT options at the same time are not compatible");
const GT_LT_CONFLICT: Failure =
  Failure::Command("ERR GT and LT options at the same time are not compatible");

/// Unit and reference frame for an expiration timestamp or duration argument.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ExpireUnit {
  /// Relative offset in seconds from the transaction clock (`EX`, `EXPIRE`, `SETEX`).
  Seconds,
  /// Relative offset in milliseconds from the transaction clock (`PX`, `PEXPIRE`, `PSETEX`).
  Millis,
  /// Absolute Unix timestamp in seconds (`EXAT`, `EXPIREAT`).
  AtSeconds,
  /// Absolute Unix timestamp in milliseconds (`PXAT`, `PEXPIREAT`).
  AtMillis,
}

impl ExpireUnit {
  const fn is_seconds(self) -> bool {
    matches!(self, Self::Seconds | Self::AtSeconds)
  }

  const fn is_relative(self) -> bool {
    matches!(self, Self::Seconds | Self::Millis)
  }
}

/// Parsed expiration option shared by `SET`, `GETEX`, `MSETEX` and future commands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ExpireOpt {
  /// Resolved absolute Unix deadline in milliseconds (`1..=i64::MAX`).
  AtMs(u64),
  /// Retain the existing key deadline (`KEEPTTL`).
  KeepTtl,
}

/// Mutating expiration commands routed through one write path.
#[derive(Clone, Copy)]
pub(super) enum ExpireCmd {
  Expire,
  ExpireAt,
  Pexpire,
  PexpireAt,
  Persist,
}

/// Read-only expiration inspection commands.
#[derive(Clone, Copy)]
pub(super) enum ExpireQueryCmd {
  Ttl,
  Pttl,
  ExpireTime,
  PexpireTime,
}

/// Converts milliseconds to seconds using Valkey's half-up rounding without overflowing.
pub(crate) const fn ms_to_rounded_secs(ms: u64) -> i64 {
  ((ms / 1000) + (ms % 1000 >= 500) as u64) as i64
}

pub(super) fn parse_expire_unit(token: &[u8]) -> Option<ExpireUnit> {
  if token.eq_ignore_ascii_case(b"EX") {
    Some(ExpireUnit::Seconds)
  } else if token.eq_ignore_ascii_case(b"PX") {
    Some(ExpireUnit::Millis)
  } else if token.eq_ignore_ascii_case(b"EXAT") {
    Some(ExpireUnit::AtSeconds)
  } else if token.eq_ignore_ascii_case(b"PXAT") {
    Some(ExpireUnit::AtMillis)
  } else {
    None
  }
}

/// Resolves a strictly positive duration or timestamp option (`EX`/`PX`/`EXAT`/`PXAT`)
/// into an absolute millisecond deadline bounded by `i64::MAX`.
pub(super) fn resolve_positive_expire_at_ms(unit: ExpireUnit, value: u64, now: u64) -> Result<u64> {
  if value == 0 {
    return Err(INTEGER);
  }
  let scale = if unit.is_seconds() { 1000_u64 } else { 1_u64 };
  let base = if unit.is_relative() { now } else { 0 };
  value
    .checked_mul(scale)
    .and_then(|ms| ms.checked_add(base))
    .filter(|&at| at <= i64::MAX as u64)
    .ok_or(INTEGER)
}

/// Resolves a signed expiration argument (`EXPIRE`/`EXPIREAT`/`PEXPIRE`/`PEXPIREAT`)
/// against the transaction clock, clamping already-expired values to `0`.
pub(super) fn resolve_expire_at_ms(unit: ExpireUnit, raw_when: i64, now: u64) -> Result<u64> {
  let scaled = if unit.is_seconds() {
    if !(MIN_SECS..=MAX_SECS).contains(&raw_when) {
      return Err(INTEGER);
    }
    raw_when * 1000
  } else {
    raw_when
  };
  let base = if unit.is_relative() {
    i64::try_from(now).map_err(|_| INTEGER)?
  } else {
    0
  };
  if scaled > i64::MAX - base {
    return Err(INTEGER);
  }
  let at = scaled.saturating_add(base);
  Ok(if at <= 0 { 0 } else { at as u64 })
}

/// Parses one `EX` / `PX` / `EXAT` / `PXAT` / `KEEPTTL` directive from `opts`.
///
/// Returns `Ok(false)` when `token` is not an expiration option so the caller can
/// handle sibling options such as `NX`, `XX` or `GET`. Rejects duplicate expiry
/// directives with `SYNTAX` and invalid or overflowing values with `INTEGER`.
pub(super) fn parse_expire_opt<'a, 'b: 'a>(
  token: &[u8],
  opts: &mut impl Iterator<Item = &'a CmdArg<'b>>,
  slot: &mut Option<ExpireOpt>,
  now: u64,
) -> Result<bool> {
  if token.eq_ignore_ascii_case(b"KEEPTTL") {
    if slot.is_some() {
      return Err(SYNTAX);
    }
    *slot = Some(ExpireOpt::KeepTtl);
    return Ok(true);
  }
  let Some(unit) = parse_expire_unit(token) else {
    return Ok(false);
  };
  if slot.is_some() {
    return Err(SYNTAX);
  }
  let value = number::<u64>(opts.next().ok_or(SYNTAX)?.as_bytes())?;
  let at = resolve_positive_expire_at_ms(unit, value, now)?;
  *slot = Some(ExpireOpt::AtMs(at));
  Ok(true)
}

pub(super) fn parse_expire_flags_until(
  args: &[CmdArg<'_>],
  stop_at: Option<&[u8]>,
) -> Result<(u8, usize)> {
  let mut flags = 0_u8;
  let mut idx = 0_usize;
  while let Some(arg) = args.get(idx) {
    let opt = arg.as_bytes();
    if stop_at.is_some_and(|kw| opt.eq_ignore_ascii_case(kw)) {
      break;
    }
    if opt.eq_ignore_ascii_case(b"NX") {
      flags |= NX;
    } else if opt.eq_ignore_ascii_case(b"XX") {
      flags |= XX;
    } else if opt.eq_ignore_ascii_case(b"GT") {
      flags |= GT;
    } else if opt.eq_ignore_ascii_case(b"LT") {
      flags |= LT;
    } else {
      return Err(SYNTAX);
    }
    idx += 1;
  }
  // Reject mutually exclusive options before touching any key.
  if flags & NX != 0 && flags & (XX | GT | LT) != 0 {
    return Err(NX_CONFLICT);
  }
  if flags & GT != 0 && flags & LT != 0 {
    return Err(GT_LT_CONFLICT);
  }
  Ok((flags, idx))
}

fn parse_expire_flags(args: &[CmdArg<'_>]) -> Result<u8> {
  parse_expire_flags_until(args, None).map(|(flags, _)| flags)
}

pub(super) fn expire_blocked(flags: u8, previous: u64, expiry: u64) -> bool {
  // Persistent keys have no deadline, so they behave as infinite TTL.
  let current = (previous != 0).then_some(previous);
  (flags & NX != 0 && current.is_some())
    || (flags & XX != 0 && current.is_none())
    || (flags & GT != 0 && current.is_none_or(|c| expiry <= c))
    || (flags & LT != 0 && current.is_some_and(|c| expiry >= c))
}

fn live_entry(raw: Option<&[u8]>, now: u64) -> Result<Option<SplitValue<'_>>> {
  Ok(
    raw
      .map(split)
      .transpose()?
      .filter(|(expires, ..)| *expires == 0 || *expires > now),
  )
}

impl<'a, K: KvStore> Batch<'a, K> {
  /// Executes `EXPIRE`, `EXPIREAT`, `PEXPIRE`, `PEXPIREAT` or `PERSIST`.
  pub(super) async fn expire_cmd(&mut self, cmd: ExpireCmd, args: &[CmdArg<'_>]) -> Result<Reply> {
    let first = args.first().ok_or(SYNTAX)?;
    let unit = match cmd {
      ExpireCmd::Expire => Some(ExpireUnit::Seconds),
      ExpireCmd::ExpireAt => Some(ExpireUnit::AtSeconds),
      ExpireCmd::Pexpire => Some(ExpireUnit::Millis),
      ExpireCmd::PexpireAt => Some(ExpireUnit::AtMillis),
      ExpireCmd::Persist => None,
    };
    let parsed = match unit {
      None => {
        if args.len() != 1 {
          return Err(SYNTAX);
        }
        None
      }
      Some(unit) => {
        if args.len() < 2 {
          return Err(SYNTAX);
        }
        let raw_when = number::<i64>(args[1].as_bytes())?;
        let flags = parse_expire_flags(&args[2..])?;
        let expiry = resolve_expire_at_ms(unit, raw_when, self.now)?;
        Some((flags, expiry))
      }
    };
    let k = key(self.head, first.as_bytes());
    let old = self.txn.get(&k, None).await?;
    let Some((previous, tag, raw)) = live_entry(old.as_deref(), self.now)? else {
      return Ok(Reply::Integer(0));
    };
    let next_expiry = match parsed {
      None => {
        if previous == 0 {
          return Ok(Reply::Integer(0));
        }
        None
      }
      Some((flags, expiry)) => {
        if expire_blocked(flags, previous, expiry) {
          return Ok(Reply::Integer(0));
        }
        Some(expiry)
      }
    };
    self.apply_expire(k, previous, tag, raw, next_expiry)?;
    Ok(Reply::Integer(1))
  }

  /// Executes `TTL`, `PTTL`, `EXPIRETIME` or `PEXPIRETIME`.
  pub(super) async fn expire_query_cmd(
    &self,
    cmd: ExpireQueryCmd,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    if args.len() != 1 {
      return Err(SYNTAX);
    }
    let k = key(self.head, args[0].as_bytes());
    let old = self.txn.get(&k, None).await?;
    let value = live_entry(old.as_deref(), self.now)?;
    let out = match value {
      None => -2,
      Some((0, ..)) => -1,
      Some((expiry, ..)) => match cmd {
        ExpireQueryCmd::Ttl => ms_to_rounded_secs(expiry - self.now),
        ExpireQueryCmd::Pttl => (expiry - self.now) as i64,
        ExpireQueryCmd::ExpireTime => ms_to_rounded_secs(expiry),
        ExpireQueryCmd::PexpireTime => expiry as i64,
      },
    };
    Ok(Reply::Integer(out))
  }

  // Single write point for deadline updates and deletions (keeps expiry index in sync).
  fn apply_expire(
    &mut self,
    k: Vec<u8>,
    previous: u64,
    tag: u8,
    raw: &[u8],
    expiry: Option<u64>,
  ) -> Result<()> {
    let target = IndexTarget::from_raw(tag, raw)?;
    match expiry {
      None => {
        self.sync_expire_index(&k, previous, 0, target)?;
        self.put(k, pack_tag(tag, raw, 0))
      }
      Some(at) if at <= self.now => {
        self.sync_expire_index(&k, previous, 0, target)?;
        self.delete(k)
      }
      Some(at) => {
        self.sync_expire_index(&k, previous, at, target)?;
        self.put(k, pack_tag(tag, raw, at))
      }
    }
  }
}
