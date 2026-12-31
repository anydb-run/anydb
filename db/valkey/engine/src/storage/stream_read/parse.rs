//! Argument parsers for Valkey 9.2 `XREAD` and `XREADGROUP`.

use anydb_valkey_proto::CmdArg;
use anydb_valkey_repl::StreamId;

use super::{
  super::{Failure, INTEGER, Result, SYNTAX, number},
  codec::{INVALID_ID, parse_exact_id},
};

const NEGATIVE_TIMEOUT: Failure = Failure::Command("ERR timeout is negative");
const UNBALANCED_XREAD: Failure = Failure::Command(
  "ERR Unbalanced 'XREAD' list of streams: for each stream key an ID or '$' must be specified.",
);
const UNBALANCED_XREADGROUP: Failure = Failure::Command(
  "ERR Unbalanced 'XREADGROUP' list of streams: for each stream key an ID or '>' must be specified.",
);
const DOLLAR_IN_XREADGROUP: Failure = Failure::Command(
  "ERR The $ ID is meaningless in the context of XREADGROUP: you want to read the history of this consumer by specifying a proper ID, or use the > ID to get new messages. The $ ID would just return an empty result set.",
);

/// Dispatched command variants for `VK3_35`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StreamReadCmd {
  Xread,
  XreadGroup,
}

/// Parsed per-stream starting ID selector.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum StreamIdSpec {
  /// Explicit stream identifier (`<ms>` or `<ms>-<seq>`).
  Exact(StreamId),
  /// `$` selector (only valid in `XREAD`; resolved to current `last_id` at command entry).
  Latest,
  /// `+` selector (only valid in `XREAD`; yields the last entry if the stream is non-empty).
  Max,
  /// `>` selector (only valid in `XREADGROUP`; delivers entries after group `last_delivered_id`).
  Undelivered,
}

/// One `(key, id_spec)` pair parsed from the `STREAMS` clause.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct StreamTarget<'a> {
  pub(crate) key: &'a [u8],
  pub(super) id: StreamIdSpec,
}

/// Validated `XREAD` or `XREADGROUP` command arguments.
#[derive(Debug)]
pub(crate) struct StreamReadArgs<'a> {
  pub(super) is_group: bool,
  pub(super) group: Option<&'a [u8]>,
  pub(super) consumer: Option<&'a [u8]>,
  pub(super) count: Option<usize>,
  pub(super) block_ms: Option<u64>,
  pub(super) noack: bool,
  pub(super) streams: Vec<StreamTarget<'a>>,
}

impl StreamReadArgs<'_> {
  /// Returns whether any stream target can wait for newly appended entries.
  pub(super) fn has_block_target(&self) -> bool {
    if self.is_group {
      self
        .streams
        .iter()
        .any(|t| matches!(t.id, StreamIdSpec::Undelivered))
    } else {
      !self.streams.is_empty()
    }
  }
}

fn parse_id_spec(raw: &[u8], is_group: bool) -> Result<StreamIdSpec> {
  if is_group {
    if raw == b">" {
      return Ok(StreamIdSpec::Undelivered);
    }
    if raw == b"$" {
      return Err(DOLLAR_IN_XREADGROUP);
    }
    if raw == b"+" {
      return Err(INVALID_ID);
    }
    return Ok(StreamIdSpec::Exact(parse_exact_id(raw)?));
  }
  if raw == b"$" {
    return Ok(StreamIdSpec::Latest);
  }
  if raw == b"+" {
    return Ok(StreamIdSpec::Max);
  }
  if raw == b">" {
    return Err(INVALID_ID);
  }
  Ok(StreamIdSpec::Exact(parse_exact_id(raw)?))
}

/// Parses `XREAD` or `XREADGROUP` arguments (excluding the command name).
pub(super) fn parse_stream_read<'a>(
  cmd: StreamReadCmd,
  args: &'a [CmdArg<'_>],
) -> Result<StreamReadArgs<'a>> {
  let is_group = matches!(cmd, StreamReadCmd::XreadGroup);
  let mut idx = 0_usize;
  let mut count: Option<usize> = None;
  let mut seen_count = false;
  let mut block_ms: Option<u64> = None;
  let mut noack = false;
  let mut group: Option<&'a [u8]> = None;
  let mut consumer: Option<&'a [u8]> = None;
  let mut streams_idx: Option<usize> = None;

  while idx < args.len() {
    let kw = args[idx].as_bytes();
    if kw.eq_ignore_ascii_case(b"STREAMS") {
      streams_idx = Some(idx + 1);
      break;
    }
    if kw.eq_ignore_ascii_case(b"COUNT") {
      if seen_count {
        return Err(SYNTAX);
      }
      let raw = args.get(idx + 1).ok_or(SYNTAX)?.as_bytes();
      let val = number::<i64>(raw)?;
      // Match Valkey `t_stream.c`: `COUNT <= 0` disables the per-stream limit.
      count = if val <= 0 {
        None
      } else {
        Some(usize::try_from(val).map_err(|_| INTEGER)?)
      };
      seen_count = true;
      idx += 2;
      continue;
    }
    if kw.eq_ignore_ascii_case(b"BLOCK") {
      if block_ms.is_some() {
        return Err(SYNTAX);
      }
      let raw = args.get(idx + 1).ok_or(SYNTAX)?.as_bytes();
      let val = number::<i64>(raw)?;
      if val < 0 {
        return Err(NEGATIVE_TIMEOUT);
      }
      block_ms = Some(u64::try_from(val).map_err(|_| INTEGER)?);
      idx += 2;
      continue;
    }
    if kw.eq_ignore_ascii_case(b"NOACK") {
      if !is_group || noack {
        return Err(SYNTAX);
      }
      noack = true;
      idx += 1;
      continue;
    }
    if kw.eq_ignore_ascii_case(b"GROUP") {
      if !is_group || group.is_some() {
        return Err(SYNTAX);
      }
      let g = args.get(idx + 1).ok_or(SYNTAX)?.as_bytes();
      let c = args.get(idx + 2).ok_or(SYNTAX)?.as_bytes();
      group = Some(g);
      consumer = Some(c);
      idx += 3;
      continue;
    }
    return Err(SYNTAX);
  }

  if is_group && (group.is_none() || consumer.is_none()) {
    return Err(SYNTAX);
  }
  let start = streams_idx.ok_or(SYNTAX)?;
  let rest = args.get(start..).ok_or(SYNTAX)?;
  if rest.is_empty() {
    return Err(SYNTAX);
  }
  if !rest.len().is_multiple_of(2) {
    return Err(if is_group {
      UNBALANCED_XREADGROUP
    } else {
      UNBALANCED_XREAD
    });
  }
  let half = rest.len() / 2;
  let mut streams = Vec::with_capacity(half);
  for i in 0..half {
    let key = rest[i].as_bytes();
    let id = parse_id_spec(rest[half + i].as_bytes(), is_group)?;
    streams.push(StreamTarget { key, id });
  }
  Ok(StreamReadArgs {
    is_group,
    group,
    consumer,
    count,
    block_ms,
    noack,
    streams,
  })
}
