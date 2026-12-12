//! Key argument positions of the data commands for ACL key-pattern checks.
//!
//! The static protocol catalogue declares every key access rule, so one scan
//! resolves the exact key arguments of a command before it reaches storage.

use core::str::from_utf8;

use anydb_valkey_proto::{
  AclCatFlags, CmdArg, CommandSpec, KeyBeginSearch, KeyFind, KeySpec, KeySpecFlags,
};

use crate::acl::{AclSelector, PERM_ALL, command_category_li, key_perm};

/// First key argument of `name` that `selector` cannot access.
///
/// The declarative key specs of the static catalogue resolve most commands.
/// A spec that depends on runtime arguments, such as the key count of a
/// scripting command or a `JSON.*` key walk, falls back to the same legacy
/// position rules the data path uses. The check stays per selector: a key that
/// one selector denies cannot be allowed by another selector of the same user.
pub(crate) fn selector_key_deny(
  selector: &AclSelector,
  name: &[u8],
  spec: Option<&CommandSpec>,
  arg_li: &[CmdArg<'_>],
) -> Option<usize> {
  // `allkeys` grants every key, so a malformed count or an unknown key spec of
  // an administrative command must reach its handler instead of failing closed.
  if selector.allows_all_keys(PERM_ALL) {
    return None;
  }
  let Some(spec) = spec else {
    return legacy_key_deny(selector, name, arg_li);
  };
  match spec_key_verdict(selector, spec.key_spec_li, arg_li) {
    KeyVerdict::Allow => None,
    KeyVerdict::Deny(idx) => Some(idx),
    KeyVerdict::Runtime => legacy_key_deny(selector, name, arg_li),
  }
}

/// Verdict of the declarative key specs of one selector.
enum KeyVerdict {
  /// Every statically known key argument is allowed.
  Allow,
  /// The key argument at the returned index is denied.
  Deny(usize),
  /// At least one spec depends on runtime arguments.
  Runtime,
}

/// Evaluates the declarative key specs, or reports that a runtime rule is
/// needed.
fn spec_key_verdict(
  selector: &AclSelector,
  key_spec_li: &[KeySpec],
  arg_li: &[CmdArg<'_>],
) -> KeyVerdict {
  if selector.allows_all_keys(PERM_ALL) {
    return KeyVerdict::Allow;
  }
  let mut runtime = false;
  for key_spec in key_spec_li {
    // `NOT_KEY` marks an argument that resembles a key but is not one.
    if key_spec.flag.contains(KeySpecFlags::NOT_KEY) {
      continue;
    }
    match key_index_li(key_spec, arg_li) {
      Ok(Some(index_li)) => {
        let perm = key_perm(key_spec.flag);
        if let Some(idx) = index_li
          .into_iter()
          .find(|&idx| !arg_allowed(selector, arg_li, idx, perm))
        {
          return KeyVerdict::Deny(idx);
        }
      }
      Ok(None) => runtime = true,
      Err(()) => return KeyVerdict::Deny(0),
    }
  }
  if runtime {
    KeyVerdict::Runtime
  } else {
    KeyVerdict::Allow
  }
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

/// First index in the half-open argument span that `selector` denies.
fn span_deny(
  selector: &AclSelector,
  arg_li: &[CmdArg<'_>],
  start: usize,
  end: usize,
) -> Option<usize> {
  (start..end.min(arg_li.len())).find(|&idx| !arg_allowed(selector, arg_li, idx, PERM_ALL))
}

/// Whether one positional argument is allowed as a key.
fn arg_allowed(selector: &AclSelector, arg_li: &[CmdArg<'_>], idx: usize, perm: u8) -> bool {
  arg_li
    .get(idx)
    .is_none_or(|arg| selector.allows_key_access(arg.as_bytes(), perm))
}

/// Runtime key positions of a command whose key spec depends on its arguments.
fn legacy_key_deny(selector: &AclSelector, name: &[u8], arg_li: &[CmdArg<'_>]) -> Option<usize> {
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
    return span_deny(selector, arg_li, 1, len);
  }
  if name.eq_ignore_ascii_case(b"MSET") || name.eq_ignore_ascii_case(b"MSETNX") {
    let mut idx = 1;
    while idx < len {
      if !arg_allowed(selector, arg_li, idx, PERM_ALL) {
        return Some(idx);
      }
      idx = idx.saturating_add(2);
    }
    return None;
  }
  if name.eq_ignore_ascii_case(b"BITOP") {
    return span_deny(selector, arg_li, 2, len);
  }
  if name.eq_ignore_ascii_case(b"BLPOP") || name.eq_ignore_ascii_case(b"BRPOP") {
    return span_deny(selector, arg_li, 1, len.saturating_sub(1));
  }
  if name.eq_ignore_ascii_case(b"LMPOP") {
    let end = arg_li
      .get(1)
      .and_then(|arg| parse_usize(arg.as_bytes()))
      .map_or(len, |count| 2_usize.saturating_add(count).min(len));
    return span_deny(selector, arg_li, 2, end);
  }
  // `SWAPDB` only names two database indexes, and the handler validates both
  // against the ACL database rule; treating an index as a key pattern would
  // wrongly deny a user that may access both databases.
  if name.eq_ignore_ascii_case(b"SWAPDB") {
    return None;
  }
  if name.eq_ignore_ascii_case(b"RENAME")
    || name.eq_ignore_ascii_case(b"RENAMENX")
    || name.eq_ignore_ascii_case(b"SMOVE")
    || name.eq_ignore_ascii_case(b"LMOVE")
    || name.eq_ignore_ascii_case(b"RPOPLPUSH")
    || name.eq_ignore_ascii_case(b"BLMOVE")
    || name.eq_ignore_ascii_case(b"COPY")
    || name.eq_ignore_ascii_case(b"ZRANGESTORE")
  {
    return span_deny(selector, arg_li, 1, 3);
  }
  if name
    .get(..5)
    .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"JSON."))
  {
    return json_key_deny(selector, name, arg_li);
  }
  if command_category_li(name, None).contains(AclCatFlags::KEYSPACE) {
    return span_deny(selector, arg_li, 1, 2);
  }
  None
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
/// arity error. An unknown name fails closed under a restricted key selector.
fn json_key_deny(selector: &AclSelector, name: &[u8], arg_li: &[CmdArg<'_>]) -> Option<usize> {
  if name.eq_ignore_ascii_case(b"JSON.MGET") {
    let last = arg_li.len().checked_sub(1)?;
    return span_deny(selector, arg_li, 1, last);
  }
  if name.eq_ignore_ascii_case(b"JSON.MSET") {
    let item_cnt = arg_li.len().checked_sub(1)?;
    if item_cnt == 0 || !item_cnt.is_multiple_of(3) {
      return None;
    }
    let mut idx = 1_usize;
    while idx < arg_li.len() {
      if !arg_allowed(selector, arg_li, idx, PERM_ALL) {
        return Some(idx);
      }
      idx += 3;
    }
    return None;
  }
  if name.eq_ignore_ascii_case(b"JSON.DEBUG") {
    return (!arg_allowed(selector, arg_li, 2, PERM_ALL)).then_some(2);
  }
  if JSON_SINGLE_CMD_LI
    .iter()
    .any(|cmd| name.eq_ignore_ascii_case(cmd))
  {
    return (!arg_allowed(selector, arg_li, 1, PERM_ALL)).then_some(1);
  }
  // An unknown `JSON.*` name has no declared key position, so a restricted
  // selector fails closed at the first non-command argument.
  Some(1)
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
