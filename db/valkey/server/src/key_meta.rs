//! Key argument positions of the data commands for ACL key-pattern checks.
//!
//! The static protocol catalogue declares every key access rule, so one scan
//! resolves the exact key arguments of a command before it reaches storage.

use core::str::from_utf8;

use anydb_valkey_proto::{CmdArg, KeyBeginSearch, KeyFind, KeySpec, command_spec};

use crate::{
  acl::AclPolicy,
  acl_category::{CommandCategory, command_category_li},
};

/// Whether every key argument of `name` is reachable under `policy`.
pub(crate) fn keys_allowed(policy: &AclPolicy, name: &[u8], arg_li: &[CmdArg<'_>]) -> bool {
  if let Some(spec) = command_spec(name) {
    if spec.key_spec_li.is_empty() {
      return true;
    }
    if let Some(ok) = spec_keys_allowed(policy, spec.key_spec_li, arg_li) {
      return ok;
    }
  }
  legacy_keys_allowed(policy, name, arg_li)
}

/// Validates every key selected by the static key specs, or `None` when a spec
/// depends on runtime arguments that the legacy rules must resolve.
fn spec_keys_allowed(
  policy: &AclPolicy,
  key_spec_li: &[KeySpec],
  arg_li: &[CmdArg<'_>],
) -> Option<bool> {
  for key_spec in key_spec_li {
    let index_li = key_index_li(key_spec, arg_li)?;
    if !index_li.iter().all(|&idx| arg_allowed(policy, arg_li, idx)) {
      return Some(false);
    }
  }
  Some(true)
}

/// Key argument positions selected by one key spec.
fn key_index_li(key_spec: &KeySpec, arg_li: &[CmdArg<'_>]) -> Option<Vec<usize>> {
  let start = match key_spec.begin_search {
    KeyBeginSearch::Index { pos } => usize::try_from(pos).ok()?,
    KeyBeginSearch::Keyword {
      keyword,
      start_from,
    } => {
      let from = usize::try_from(start_from).ok()?;
      let at = arg_li
        .iter()
        .enumerate()
        .skip(from)
        .find(|(_, arg)| arg.as_bytes().eq_ignore_ascii_case(keyword))
        .map(|(idx, _)| idx)?;
      at.checked_add(1)?
    }
    KeyBeginSearch::Unknown => return None,
  };
  match key_spec.key_find {
    KeyFind::Range {
      last_key,
      step,
      limit,
    } => range_index_li(start, last_key, step, limit, arg_li.len()),
    KeyFind::KeyNum {
      key_num_idx,
      first_key,
      step,
    } => {
      let num_idx = usize::try_from(key_num_idx).ok()?;
      let count = usize::try_from(parse_i64(arg_li.get(num_idx)?.as_bytes())?).ok()?;
      let first = usize::try_from(first_key).ok()?;
      let step = usize::try_from(step).ok()?;
      if step == 0 {
        return None;
      }
      Some((0..count).map(|idx| first + idx * step).collect())
    }
    KeyFind::Unknown => None,
  }
}

/// Absolute key positions of one `Range` spec.
fn range_index_li(
  start: usize,
  last_key: i32,
  step: i32,
  limit: i32,
  arg_cnt: usize,
) -> Option<Vec<usize>> {
  let step = usize::try_from(step).ok()?;
  if step == 0 || start >= arg_cnt {
    return Some(Vec::new());
  }
  let last = if last_key >= 0 {
    start.checked_add(usize::try_from(last_key).ok()?)?
  } else {
    arg_cnt.checked_sub(usize::try_from(last_key.unsigned_abs()).ok()?)?
  };
  let last = last.min(arg_cnt.saturating_sub(1));
  let mut index_li = Vec::new();
  let mut idx = start;
  while idx <= last {
    index_li.push(idx);
    if limit > 1 {
      // `limit` stops after 1/limit of the remaining arguments.
      let cap = arg_cnt.saturating_sub(start) / usize::try_from(limit).ok()?;
      if index_li.len() >= cap {
        break;
      }
    }
    idx = idx.checked_add(step)?;
  }
  Some(index_li)
}

/// Whether every key in the half-open argument span is allowed.
fn span_allowed(policy: &AclPolicy, arg_li: &[CmdArg<'_>], start: usize, end: usize) -> bool {
  (start..end.min(arg_li.len())).all(|idx| arg_allowed(policy, arg_li, idx))
}

/// Whether one positional argument is allowed as a key.
fn arg_allowed(policy: &AclPolicy, arg_li: &[CmdArg<'_>], idx: usize) -> bool {
  arg_li
    .get(idx)
    .is_none_or(|arg| policy.allows_key(arg.as_bytes()))
}

/// Fallback key positions for a spec that depends on runtime arguments.
fn legacy_keys_allowed(policy: &AclPolicy, name: &[u8], arg_li: &[CmdArg<'_>]) -> bool {
  let len = arg_li.len();
  if name.eq_ignore_ascii_case(b"MGET")
    || name.eq_ignore_ascii_case(b"DEL")
    || name.eq_ignore_ascii_case(b"UNLINK")
    || name.eq_ignore_ascii_case(b"EXISTS")
    || name.eq_ignore_ascii_case(b"SDIFF")
    || name.eq_ignore_ascii_case(b"SINTER")
    || name.eq_ignore_ascii_case(b"SUNION")
    || name.eq_ignore_ascii_case(b"SDIFFSTORE")
    || name.eq_ignore_ascii_case(b"SINTERSTORE")
    || name.eq_ignore_ascii_case(b"SUNIONSTORE")
    || name.eq_ignore_ascii_case(b"PFCOUNT")
    || name.eq_ignore_ascii_case(b"PFMERGE")
    || name.eq_ignore_ascii_case(b"WATCH")
  {
    return span_allowed(policy, arg_li, 1, len);
  }
  if name.eq_ignore_ascii_case(b"MSET") || name.eq_ignore_ascii_case(b"MSETNX") {
    let mut idx = 1;
    while idx < len {
      if !arg_allowed(policy, arg_li, idx) {
        return false;
      }
      idx = idx.saturating_add(2);
    }
    return true;
  }
  if name.eq_ignore_ascii_case(b"BITOP") {
    return span_allowed(policy, arg_li, 2, len);
  }
  if name.eq_ignore_ascii_case(b"BLPOP") || name.eq_ignore_ascii_case(b"BRPOP") {
    return span_allowed(policy, arg_li, 1, len.saturating_sub(1));
  }
  if name.eq_ignore_ascii_case(b"LMPOP") {
    let end = arg_li
      .get(1)
      .and_then(|arg| parse_usize(arg.as_bytes()))
      .map_or(len, |count| 2_usize.saturating_add(count).min(len));
    return span_allowed(policy, arg_li, 2, end);
  }
  if name.eq_ignore_ascii_case(b"RENAME")
    || name.eq_ignore_ascii_case(b"RENAMENX")
    || name.eq_ignore_ascii_case(b"SMOVE")
    || name.eq_ignore_ascii_case(b"LMOVE")
    || name.eq_ignore_ascii_case(b"BLMOVE")
    || name.eq_ignore_ascii_case(b"COPY")
    || name.eq_ignore_ascii_case(b"ZRANGESTORE")
  {
    return span_allowed(policy, arg_li, 1, 3);
  }
  if command_category_li(name).contains(CommandCategory::KeySpace) {
    return span_allowed(policy, arg_li, 1, 2);
  }
  true
}

/// Parses a strict signed integer argument.
fn parse_i64(raw: &[u8]) -> Option<i64> {
  from_utf8(raw).ok()?.parse().ok()
}

/// Parses a strict decimal argument count.
fn parse_usize(raw: &[u8]) -> Option<usize> {
  if raw.is_empty() {
    return None;
  }
  let mut value = 0_usize;
  for byte in raw {
    if !byte.is_ascii_digit() {
      return None;
    }
    value = value
      .checked_mul(10)
      .and_then(|acc| acc.checked_add(usize::from(byte - b'0')))?;
  }
  Some(value)
}
