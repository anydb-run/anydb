//! MariaDB `ENUM` and `SET` value conversion.
//!
//! `ENUM` stores a one-based index and `SET` stores a `u64` bitmask. Both keep
//! the declaration order of their member list, so conversion is a linear scan
//! over at most 64 members.

use crate::error::{Error, Result};

/// Largest number of members a MariaDB `SET` bitmask can represent.
pub const MAX_SET_MEMBER_CNT: usize = 64;

/// One-based index of `value` in an `ENUM` declaration.
pub fn enum_index(member_li: &[&str], value: &str) -> Result<u16> {
  if member_li.len() > usize::from(u16::MAX) {
    return Err(Error::InvalidArgument("ENUM has more than 65535 members"));
  }
  let Some(position) = member_li.iter().position(|member| *member == value) else {
    return Err(Error::InvalidArgument("unknown ENUM member"));
  };
  u16::try_from(position + 1).map_err(|_| Error::InvalidArgument("ENUM index overflow"))
}

/// Member text stored at a one-based `ENUM` index.
///
/// Index `0` is MariaDB's implicit empty error value, so it has no declared
/// member spelling and is rejected here.
pub fn enum_text<'a>(member_li: &[&'a str], index: u16) -> Result<&'a str> {
  if index == 0 {
    return Err(Error::InvalidArgument("ENUM index zero is the error value"));
  }
  member_li
    .get(usize::from(index) - 1)
    .copied()
    .ok_or(Error::InvalidArgument("ENUM index out of range"))
}

/// Builds a `SET` bitmask from a comma-separated member list.
pub fn set_mask(member_li: &[&str], value: &str) -> Result<u64> {
  if member_li.len() > MAX_SET_MEMBER_CNT {
    return Err(Error::InvalidArgument("SET has more than 64 members"));
  }
  let trimmed = value.trim();
  if trimmed.is_empty() {
    return Ok(0);
  }
  let mut mask = 0_u64;
  for part in trimmed.split(',') {
    let name = part.trim();
    if name.is_empty() {
      return Err(Error::InvalidArgument("empty SET member"));
    }
    let Some(position) = member_li.iter().position(|member| *member == name) else {
      return Err(Error::InvalidArgument("unknown SET member"));
    };
    mask |= 1_u64 << position;
  }
  Ok(mask)
}

/// Renders a `SET` bitmask in declaration order.
pub fn set_text(member_li: &[&str], mask: u64) -> Result<String> {
  if member_li.len() > MAX_SET_MEMBER_CNT {
    return Err(Error::InvalidArgument("SET has more than 64 members"));
  }
  let defined = if member_li.len() == MAX_SET_MEMBER_CNT {
    u64::MAX
  } else {
    (1_u64 << member_li.len()) - 1
  };
  if mask & !defined != 0 {
    return Err(Error::InvalidArgument("SET bitmask has undefined bits"));
  }
  let mut out = String::new();
  for (position, member) in member_li.iter().enumerate() {
    if mask & (1_u64 << position) == 0 {
      continue;
    }
    if !out.is_empty() {
      out.push(',');
    }
    out.push_str(member);
  }
  Ok(out)
}

/// One-based indexes of every member selected by `mask`.
pub fn set_index_li(member_li: &[&str], mask: u64) -> Result<Vec<u16>> {
  if member_li.len() > MAX_SET_MEMBER_CNT {
    return Err(Error::InvalidArgument("SET has more than 64 members"));
  }
  let mut index_li = Vec::new();
  for (position, _) in member_li.iter().enumerate() {
    if mask & (1_u64 << position) != 0 {
      index_li.push(
        u16::try_from(position + 1).map_err(|_| Error::InvalidArgument("SET index overflow"))?,
      );
    }
  }
  Ok(index_li)
}
