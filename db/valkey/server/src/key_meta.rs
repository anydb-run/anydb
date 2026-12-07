//! Key argument positions of the data commands for ACL key-pattern checks.
//!
//! A few data commands take more than one key or interleave keys with values,
//! so the generic single-key keyspace rule is not enough. Every argument this
//! module classifies as a key is validated against the session `~pattern`
//! rules before the command reaches the storage wave.

use anydb_valkey_proto::CmdArg;

use crate::{
  acl::AclPolicy,
  acl_category::{CommandCategory, command_category_li},
};

/// Whether every key argument of `name` is reachable under `policy`.
pub(crate) fn keys_allowed(policy: &AclPolicy, name: &[u8], arg_li: &[CmdArg<'_>]) -> bool {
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
    // `BITOP <op> <destination> <source> ...`: the operation is not a key.
    return span_allowed(policy, arg_li, 2, len);
  }
  if name.eq_ignore_ascii_case(b"BLPOP") || name.eq_ignore_ascii_case(b"BRPOP") {
    // The trailing timeout is not a key.
    return span_allowed(policy, arg_li, 1, len.saturating_sub(1));
  }
  if name.eq_ignore_ascii_case(b"LMPOP") {
    // `LMPOP <numkeys> <key> ...`: only the declared key count follows.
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
  if command_category_li(name).contains(&CommandCategory::KeySpace) {
    return span_allowed(policy, arg_li, 1, 2);
  }
  true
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
