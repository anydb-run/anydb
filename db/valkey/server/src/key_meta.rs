//! Key argument positions of the data commands for ACL key-pattern checks.
//!
//! The static protocol catalogue declares every key access rule, so one scan
//! resolves the exact key arguments of a command before it reaches storage.

use core::str::from_utf8;

use anydb_valkey_proto::{
  AclCatFlags, CmdArg, KeyBeginSearch, KeyFind, KeySpec, KeySpecFlags, command_spec,
};

use crate::acl::{AclPolicy, PERM_ALL, command_category_li, key_perm};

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
///
/// A malformed key count, a non-numeric count argument or an out-of-range key
/// position fails closed with `Some(false)`; only a genuinely unknowable spec
/// falls back to the legacy rules.
fn spec_keys_allowed(
  policy: &AclPolicy,
  key_spec_li: &[KeySpec],
  arg_li: &[CmdArg<'_>],
) -> Option<bool> {
  for key_spec in key_spec_li {
    // `NOT_KEY` marks an argument that resembles a key but is not one.
    if key_spec.flag.contains(KeySpecFlags::NOT_KEY) {
      continue;
    }
    match key_index_li(key_spec, arg_li) {
      Ok(Some(index_li)) => {
        let perm = key_perm(key_spec.flag);
        if !index_li
          .iter()
          .all(|&idx| arg_allowed(policy, arg_li, idx, perm))
        {
          return Some(false);
        }
      }
      Ok(None) => return None,
      Err(()) => return Some(false),
    }
  }
  Some(true)
}

/// Key argument positions selected by one key spec.
///
/// Returns `Ok(None)` when the spec depends on runtime arguments the legacy
/// rules must resolve, and `Err(())` when the arguments are malformed or the
/// selected position is out of range.
pub(crate) fn key_index_li(
  key_spec: &KeySpec,
  arg_li: &[CmdArg<'_>],
) -> Result<Option<Vec<usize>>, ()> {
  let start = match key_spec.begin_search {
    KeyBeginSearch::Index { pos } => usize::try_from(pos).map_err(|_| ())?,
    KeyBeginSearch::Keyword {
      keyword,
      start_from,
    } => {
      let from = usize::try_from(start_from).map_err(|_| ())?;
      match arg_li
        .iter()
        .enumerate()
        .skip(from)
        .find(|(_, arg)| arg.as_bytes().eq_ignore_ascii_case(keyword))
      {
        Some((idx, _)) => idx.checked_add(1).ok_or(())?,
        // An optional clause such as `STORE`, `KEYS` or `STREAMS` is absent,
        // so this spec selects no key at all.
        None => return Ok(Some(Vec::new())),
      }
    }
    KeyBeginSearch::Unknown => return Ok(None),
  };
  let index_li = match key_spec.key_find {
    KeyFind::Range {
      last_key,
      step,
      limit,
    } => range_index_li(start, last_key, step, limit, arg_li.len()).ok_or(())?,
    KeyFind::KeyNum {
      key_num_idx,
      first_key,
      step,
    } => {
      let num_idx = start
        .checked_add(usize::try_from(key_num_idx).map_err(|_| ())?)
        .ok_or(())?;
      let count_arg = arg_li.get(num_idx).ok_or(())?;
      let count = usize::try_from(parse_i64(count_arg.as_bytes()).ok_or(())?).map_err(|_| ())?;
      let first = start
        .checked_add(usize::try_from(first_key).map_err(|_| ())?)
        .ok_or(())?;
      let step = usize::try_from(step).map_err(|_| ())?;
      if step == 0 {
        return Err(());
      }
      // The count cannot exceed the remaining argument span, so a hostile
      // key count can never drive an unbounded allocation or a silent skip.
      let span = arg_li.len().checked_sub(first).ok_or(())?;
      if count > span {
        return Err(());
      }
      let mut index_li = Vec::with_capacity(count);
      for idx in 0..count {
        let pos = first
          .checked_add(idx.checked_mul(step).ok_or(())?)
          .ok_or(())?;
        if pos >= arg_li.len() {
          return Err(());
        }
        index_li.push(pos);
      }
      index_li
    }
    KeyFind::Unknown => return Ok(None),
  };
  Ok(Some(index_li))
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
  // `limit` stops after 1/limit of the remaining arguments.
  let cap = if limit > 1 {
    Some(arg_cnt.saturating_sub(start) / usize::try_from(limit).ok()?)
  } else {
    None
  };
  if cap == Some(0) {
    return Some(Vec::new());
  }
  let mut index_li = Vec::new();
  let mut idx = start;
  while idx <= last {
    index_li.push(idx);
    if cap.is_some_and(|cap| index_li.len() >= cap) {
      break;
    }
    idx = idx.checked_add(step)?;
  }
  Some(index_li)
}

/// Whether every key in the half-open argument span is allowed.
fn span_allowed(policy: &AclPolicy, arg_li: &[CmdArg<'_>], start: usize, end: usize) -> bool {
  (start..end.min(arg_li.len())).all(|idx| arg_allowed(policy, arg_li, idx, PERM_ALL))
}

/// Whether one positional argument is allowed as a key.
fn arg_allowed(policy: &AclPolicy, arg_li: &[CmdArg<'_>], idx: usize, perm: u8) -> bool {
  arg_li
    .get(idx)
    .is_none_or(|arg| policy.allows_key_access(arg.as_bytes(), perm))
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
      if !arg_allowed(policy, arg_li, idx, PERM_ALL) {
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
  // `SWAPDB` only names two database indexes, and the handler validates both
  // against the ACL database rule; treating an index as a key pattern would
  // wrongly deny a user that may access both databases.
  if name.eq_ignore_ascii_case(b"SWAPDB") {
    return true;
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
  if name
    .get(..5)
    .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"JSON."))
  {
    return json_keys_allowed(policy, name, arg_li);
  }
  if command_category_li(name, None).contains(AclCatFlags::KEYSPACE) {
    return span_allowed(policy, arg_li, 1, 2);
  }
  true
}

/// Single-key `JSON.*` commands.
const JSON_SINGLE_CMD_LI: [&[u8]; 21] = [
  b"JSON.SET",
  b"JSON.GET",
  b"JSON.MERGE",
  b"JSON.DEL",
  b"JSON.FORGET",
  b"JSON.TYPE",
  b"JSON.STRLEN",
  b"JSON.STRAPPEND",
  b"JSON.NUMINCRBY",
  b"JSON.NUMMULTBY",
  b"JSON.TOGGLE",
  b"JSON.CLEAR",
  b"JSON.OBJKEYS",
  b"JSON.OBJLEN",
  b"JSON.RESP",
  b"JSON.ARRAPPEND",
  b"JSON.ARRINDEX",
  b"JSON.ARRINSERT",
  b"JSON.ARRLEN",
  b"JSON.ARRPOP",
  b"JSON.ARRTRIM",
];

/// Key positions of one `JSON.*` invocation.
///
/// Every command is matched explicitly so an unrecognized `JSON.*` name fails
/// closed instead of slipping through the generic key-space fallback. Known
/// commands only validate the key positions that actually exist: a missing
/// argument is left to the command handler, which answers with the precise
/// arity error. An unknown name reaches the dispatcher as `unknown command`
/// under an unrestricted key policy and fails closed under a restricted one.
fn json_keys_allowed(policy: &AclPolicy, name: &[u8], arg_li: &[CmdArg<'_>]) -> bool {
  if name.eq_ignore_ascii_case(b"JSON.MGET") {
    let Some(last) = arg_li.len().checked_sub(1) else {
      return true;
    };
    return span_allowed(policy, arg_li, 1, last);
  }
  if name.eq_ignore_ascii_case(b"JSON.MSET") {
    let Some(item_cnt) = arg_li.len().checked_sub(1) else {
      return true;
    };
    if item_cnt == 0 || !item_cnt.is_multiple_of(3) {
      return true;
    }
    let mut idx = 1_usize;
    while idx < arg_li.len() {
      if !arg_allowed(policy, arg_li, idx, PERM_ALL) {
        return false;
      }
      idx += 3;
    }
    return true;
  }
  if name.eq_ignore_ascii_case(b"JSON.DEBUG") {
    return arg_allowed(policy, arg_li, 2, PERM_ALL);
  }
  if JSON_SINGLE_CMD_LI
    .iter()
    .any(|cmd| name.eq_ignore_ascii_case(cmd))
  {
    return arg_allowed(policy, arg_li, 1, PERM_ALL);
  }
  policy.allows_all_keys(PERM_ALL)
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
