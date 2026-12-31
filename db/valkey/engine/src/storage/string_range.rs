//! String byte-range read/write, append and length commands.
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::{CmdArg, MAX_BULK_LEN};

use super::{
  Batch, Failure, Result, SYNTAX, TAG_STRING, WRONGTYPE, count_reply, key, number, split,
};

// Matches the 8-byte little-endian expiry plus 1-byte type tag used by `pack_tag`.
const STRING_HDR_LEN: usize = 9;
const OFFSET_RANGE: Failure = Failure::Command("ERR offset is out of range");
const STRING_TOO_BIG: Failure =
  Failure::Command("ERR string exceeds maximum allowed size (proto-max-bulk-len)");

#[derive(Clone, Copy)]
pub(super) enum StringRangeCmd {
  /// Shared by `GETRANGE` and its legacy alias `SUBSTR`.
  GetRange,
  SetRange,
  Append,
  Strlen,
}

/// Validates a stored value as a live string and returns its expiry and borrowed bytes.
type LiveString<'a> = (u64, &'a [u8]);

fn live_string_entry(raw: Option<&[u8]>, now: u64) -> Result<Option<LiveString<'_>>> {
  match raw.map(split).transpose()? {
    None => Ok(None),
    Some((expiry, ..)) if expiry != 0 && expiry <= now => Ok(None),
    Some((expiry, TAG_STRING, body)) => Ok(Some((expiry, body))),
    Some(_) => Err(WRONGTYPE),
  }
}

/// Ensures `base + extra` does not overflow or exceed `MAX_BULK_LEN` before allocation.
pub(super) fn checked_string_len(base: usize, extra: usize) -> Result<usize> {
  base
    .checked_add(extra)
    .filter(|&len| len <= MAX_BULK_LEN)
    .ok_or(STRING_TOO_BIG)
}

/// Returns the borrowed byte slice selected by Valkey `GETRANGE` / `SUBSTR` semantics.
///
/// Negative indices count backward from `body.len()` and clamp to `0`, except
/// that an inverted negative-only pair (`start < 0 && end < 0 && start > end`)
/// returns an empty slice to match Valkey 9.2 `t_string.c`.
pub(super) fn string_range(body: &[u8], start: i64, end: i64) -> &[u8] {
  if body.is_empty() || (start < 0 && end < 0 && start > end) {
    return &[];
  }
  let Ok(len) = i64::try_from(body.len()) else {
    return &[];
  };
  let start = if start < 0 {
    len.saturating_add(start).max(0)
  } else {
    start
  };
  let end = if end < 0 {
    len.saturating_add(end).max(0)
  } else {
    end
  };
  let end = end.min(len - 1);
  if start > end {
    return &[];
  }
  match (usize::try_from(start), usize::try_from(end)) {
    (Ok(s), Ok(e)) => body.get(s..=e).unwrap_or(&[]),
    _ => &[],
  }
}

/// Allocates a single packed string buffer with its header reserved for `body_len` bytes.
fn pack_header(body_len: usize, expiry: u64) -> Result<Vec<u8>> {
  let total = STRING_HDR_LEN.checked_add(body_len).ok_or(STRING_TOO_BIG)?;
  let mut out = Vec::with_capacity(total);
  out.extend_from_slice(&expiry.to_le_bytes());
  out.push(TAG_STRING);
  Ok(out)
}

/// Builds the packed `SETRANGE` value in one allocation after validating the resulting size.
///
/// Callers handle empty `value` before calling this helper so missing keys are
/// never materialized with zero padding.
pub(super) fn pack_setrange(
  old: &[u8],
  offset: usize,
  value: &[u8],
  expiry: u64,
) -> Result<(Vec<u8>, usize)> {
  let end = checked_string_len(offset, value.len())?;
  let new_len = old.len().max(end);
  let mut out = pack_header(new_len, expiry)?;
  if offset >= old.len() {
    out.extend_from_slice(old);
    out.resize(STRING_HDR_LEN + offset, 0);
    out.extend_from_slice(value);
  } else {
    out.extend_from_slice(&old[..offset]);
    out.extend_from_slice(value);
    if end < old.len() {
      out.extend_from_slice(&old[end..]);
    }
  }
  Ok((out, new_len))
}

/// Builds the packed `APPEND` value in one allocation after validating the resulting size.
pub(super) fn pack_append(old: &[u8], value: &[u8], expiry: u64) -> Result<(Vec<u8>, usize)> {
  let new_len = checked_string_len(old.len(), value.len())?;
  let mut out = pack_header(new_len, expiry)?;
  out.extend_from_slice(old);
  out.extend_from_slice(value);
  Ok((out, new_len))
}

impl<'a, K: KvStore> Batch<'a, K> {
  pub(super) async fn string_range_cmd(
    &mut self,
    cmd: StringRangeCmd,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    let first = args.first().ok_or(SYNTAX)?;
    let k = key(self.head, first.as_bytes());
    match cmd {
      StringRangeCmd::GetRange => self.getrange(&k, args).await,
      StringRangeCmd::SetRange => self.setrange(k, args).await,
      StringRangeCmd::Append => self.append(k, args).await,
      StringRangeCmd::Strlen => self.strlen(&k, args).await,
    }
  }

  async fn getrange(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    let [_, start_arg, end_arg] = args else {
      return Err(SYNTAX);
    };
    // Parse range integers before checking the key type to match Valkey 9.2.
    let start = number::<i64>(start_arg.as_bytes())?;
    let end = number::<i64>(end_arg.as_bytes())?;
    let old = self.txn.get(k, None).await?;
    let Some((_, body)) = live_string_entry(old.as_deref(), self.now)? else {
      return Ok(Reply::Bulk(Vec::new()));
    };
    Ok(Reply::Bulk(string_range(body, start, end).to_vec()))
  }

  async fn setrange(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    let [_, offset_arg, val_arg] = args else {
      return Err(SYNTAX);
    };
    let offset = number::<i64>(offset_arg.as_bytes())?;
    if offset < 0 {
      return Err(OFFSET_RANGE);
    }
    let offset = usize::try_from(offset).map_err(|_| OFFSET_RANGE)?;
    let value = val_arg.as_bytes();
    let old = self.txn.get(&k, None).await?;
    let (expiry, body) = live_string_entry(old.as_deref(), self.now)?.unwrap_or((0, &[]));
    if value.is_empty() {
      return count_reply(body.len());
    }
    let (packed, new_len) = pack_setrange(body, offset, value, expiry)?;
    self.put(k, packed)?;
    count_reply(new_len)
  }

  async fn append(&mut self, k: Vec<u8>, args: &[CmdArg<'_>]) -> Result<Reply> {
    let [_, val_arg] = args else {
      return Err(SYNTAX);
    };
    let value = val_arg.as_bytes();
    let old = self.txn.get(&k, None).await?;
    let entry = live_string_entry(old.as_deref(), self.now)?;
    if let Some((_, body)) = entry
      && value.is_empty()
    {
      return count_reply(body.len());
    }
    let (expiry, body) = entry.unwrap_or((0, &[]));
    let (packed, new_len) = pack_append(body, value, expiry)?;
    self.put(k, packed)?;
    count_reply(new_len)
  }

  async fn strlen(&self, k: &[u8], args: &[CmdArg<'_>]) -> Result<Reply> {
    if args.len() != 1 {
      return Err(SYNTAX);
    }
    let old = self.txn.get(k, None).await?;
    let len = live_string_entry(old.as_deref(), self.now)?.map_or(0, |(_, body)| body.len());
    count_reply(len)
  }
}
