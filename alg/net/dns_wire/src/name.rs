use alloc::{string::String, vec::Vec};
use core::str;

use crate::{
  error::{Error, Result},
  types::{MAX_LABEL_LEN, MAX_NAME_LEN, MAX_PTR_JUMP},
};

const PTR_TAG: u8 = 0xc0;
const PTR_MASK: u8 = 0x3f;
const MAX_PTR_OFFSET: usize = 0x3fff;
const COMPRESS_CAP: usize = 64;
const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0100_0000_01b3;

/// Fixed-capacity stack table mapping compressed suffix hashes to packet offsets.
pub(crate) struct NameTable {
  entry_li: [(u64, u16); COMPRESS_CAP],
  len: usize,
}

impl NameTable {
  #[inline]
  pub(crate) const fn new() -> Self {
    Self {
      entry_li: [(0, 0); COMPRESS_CAP],
      len: 0,
    }
  }

  /// Drops any entries whose offset is at or beyond `limit` after a rollback.
  #[inline]
  pub(crate) fn invalidate_from(&mut self, limit: usize) {
    let mut write_idx = 0;
    let mut read_idx = 0;
    while read_idx < self.len {
      let entry = self.entry_li[read_idx];
      if (entry.1 as usize) < limit {
        self.entry_li[write_idx] = entry;
        write_idx += 1;
      }
      read_idx += 1;
    }
    self.len = write_idx;
  }

  fn find(&self, packet: &[u8], hash: u64, suffix: &str) -> Option<u16> {
    self
      .entry_li
      .iter()
      .take(self.len)
      .find_map(|&(entry_hash, offset)| {
        if entry_hash == hash && wire_suffix_eq(packet, offset as usize, suffix) {
          Some(offset)
        } else {
          None
        }
      })
  }

  #[inline]
  fn insert(&mut self, hash: u64, offset: usize) {
    if offset == 0 || offset > MAX_PTR_OFFSET || self.len >= COMPRESS_CAP {
      return;
    }
    self.entry_li[self.len] = (hash, offset as u16);
    self.len += 1;
  }
}

/// Validates and strips at most one trailing dot, returning the trimmed view.
pub(crate) fn strip_and_validate(name: &str) -> Result<&str> {
  if name.is_empty() || name == "." {
    return Ok("");
  }
  let trimmed = name.strip_suffix('.').unwrap_or(name);
  if trimmed.is_empty() {
    return Err(Error::EmptyLabel);
  }
  let mut wire_len: usize = 1; // Trailing root label byte.
  for label in trimmed.split('.') {
    let len = label.len();
    if len == 0 {
      return Err(Error::EmptyLabel);
    }
    if len > MAX_LABEL_LEN {
      return Err(Error::LabelTooLong);
    }
    if label.bytes().any(|b| b == 0) {
      return Err(Error::InvalidName);
    }
    wire_len = wire_len.checked_add(len + 1).ok_or(Error::NameTooLong)?;
    if wire_len > MAX_NAME_LEN {
      return Err(Error::NameTooLong);
    }
  }
  Ok(trimmed)
}

/// Validates a domain name, strips a trailing dot, and converts ASCII bytes to lowercase.
///
/// The root domain (`""` or `"."`) normalizes to `""`.
pub fn normalize_name(name: &str) -> Result<String> {
  let trimmed = strip_and_validate(name)?;
  let mut out = String::with_capacity(trimmed.len());
  for b in trimmed.bytes() {
    out.push(b.to_ascii_lowercase() as char);
  }
  Ok(out)
}

/// Encodes a domain name into reversed lowercase labels separated and terminated by `\0`.
///
/// Suitable for lexicographically ordered storage keys and wildcard prefix fallback.
/// The root domain (`""` or `"."`) encodes to an empty byte vector.
pub fn reverse_owner_key(name: &str) -> Result<Vec<u8>> {
  let trimmed = strip_and_validate(name)?;
  if trimmed.is_empty() {
    return Ok(Vec::new());
  }
  let mut out = Vec::with_capacity(trimmed.len() + 1);
  for label in trimmed.rsplit('.') {
    out.extend(label.bytes().map(|b| b.to_ascii_lowercase()));
    out.push(0);
  }
  Ok(out)
}

/// Encodes a domain name into uncompressed RFC 1035 label wire format.
///
/// The domain name is validated and normalized (trailing dot stripped, ASCII lowercased)
/// before encoding. The root domain (`""` or `"."`) encodes to the single root byte `[0]`.
pub fn encode_name_wire(name: &str) -> Result<Vec<u8>> {
  let trimmed = strip_and_validate(name)?;
  if trimmed.is_empty() {
    return Ok(Vec::from([0]));
  }
  let mut out = Vec::with_capacity(trimmed.len() + 2);
  for label in trimmed.split('.') {
    out.push(label.len() as u8);
    out.extend(label.bytes().map(|b| b.to_ascii_lowercase()));
  }
  out.push(0);
  Ok(out)
}

/// Encodes a validated domain name into DNS wire format, optionally compressing suffixes.
pub(crate) fn encode_name(
  name: &str,
  out: &mut Vec<u8>,
  mut table: Option<&mut NameTable>,
) -> Result<()> {
  let trimmed = strip_and_validate(name)?;
  if trimmed.is_empty() {
    out.push(0);
    return Ok(());
  }

  let mut rest = trimmed;
  loop {
    let hash = suffix_hash(rest);
    if let Some(tbl) = table.as_deref()
      && let Some(target) = tbl.find(out, hash, rest)
    {
      let ptr = ((PTR_TAG as u16) << 8) | target;
      out.extend_from_slice(&ptr.to_be_bytes());
      return Ok(());
    }

    let cur_offset = out.len();
    if let Some(tbl) = table.as_deref_mut() {
      tbl.insert(hash, cur_offset);
    }

    match rest.split_once('.') {
      Some((label, tail)) => {
        out.push(label.len() as u8);
        out.extend_from_slice(label.as_bytes());
        rest = tail;
      }
      None => {
        out.push(rest.len() as u8);
        out.extend_from_slice(rest.as_bytes());
        out.push(0);
        return Ok(());
      }
    }
  }
}

/// Decodes a DNS wire domain name starting at `start`, returning `(name, next_offset)`.
///
/// Enforces strictly backward compression pointers (`target < pos`), rejects self-references
/// and cycles, caps jumps at [`MAX_PTR_JUMP`], labels at [`MAX_LABEL_LEN`], and expanded
/// wire length at [`MAX_NAME_LEN`].
pub(crate) fn decode_name(packet: &[u8], start: usize) -> Result<(String, usize)> {
  if start >= packet.len() {
    return Err(Error::Truncated);
  }

  let mut out = String::new();
  let mut pos = start;
  let mut next_offset = start;
  let mut jumped = false;
  let mut jump_count: usize = 0;
  let mut wire_len: usize = 0;

  loop {
    let len_byte = *packet.get(pos).ok_or(Error::Truncated)?;
    if len_byte == 0 {
      wire_len = wire_len.checked_add(1).ok_or(Error::NameTooLong)?;
      if wire_len > MAX_NAME_LEN {
        return Err(Error::NameTooLong);
      }
      if !jumped {
        next_offset = pos + 1;
      }
      return Ok((out, next_offset));
    }

    let tag = len_byte & PTR_TAG;
    if tag == PTR_TAG {
      let low = *packet.get(pos + 1).ok_or(Error::Truncated)?;
      let target = (((len_byte & PTR_MASK) as usize) << 8) | (low as usize);
      // Strictly backward jump prevents forward pointers, self-loops, and cycles.
      if target >= pos {
        return Err(Error::InvalidPtr);
      }
      jump_count += 1;
      if jump_count > MAX_PTR_JUMP {
        return Err(Error::PtrJumpLimit);
      }
      if !jumped {
        next_offset = pos + 2;
        jumped = true;
      }
      pos = target;
      continue;
    }

    if tag != 0 {
      // Reserved label length prefixes (01xxxxxx, 10xxxxxx) are rejected.
      return Err(Error::InvalidName);
    }

    let label_len = len_byte as usize;
    if label_len > MAX_LABEL_LEN {
      return Err(Error::LabelTooLong);
    }
    wire_len = wire_len
      .checked_add(label_len + 1)
      .ok_or(Error::NameTooLong)?;
    if wire_len > MAX_NAME_LEN {
      return Err(Error::NameTooLong);
    }

    let label_start = pos + 1;
    let label_end = label_start.checked_add(label_len).ok_or(Error::Truncated)?;
    let label_byte_li = packet.get(label_start..label_end).ok_or(Error::Truncated)?;
    let label = str::from_utf8(label_byte_li).map_err(|_| Error::InvalidName)?;
    if label.bytes().any(|b| b == 0) {
      return Err(Error::InvalidName);
    }

    if !out.is_empty() {
      out.push('.');
    }
    out.push_str(label);
    pos = label_end;
  }
}

/// Computes a case-insensitive FNV-1a hash of a dot-separated domain suffix.
#[inline]
fn suffix_hash(suffix: &str) -> u64 {
  let mut hash = FNV_OFFSET;
  for b in suffix.bytes() {
    hash ^= b.to_ascii_lowercase() as u64;
    hash = hash.wrapping_mul(FNV_PRIME);
  }
  hash
}

/// Checks whether a wire name at `offset` matches `suffix` case-insensitively.
fn wire_suffix_eq(packet: &[u8], mut offset: usize, suffix: &str) -> bool {
  let mut jump_count: usize = 0;
  let mut label_iter = suffix.split('.');

  loop {
    let Some(&len_byte) = packet.get(offset) else {
      return false;
    };
    if len_byte == 0 {
      return label_iter.next().is_none();
    }
    let tag = len_byte & PTR_TAG;
    if tag == PTR_TAG {
      let Some(&low) = packet.get(offset + 1) else {
        return false;
      };
      let target = (((len_byte & PTR_MASK) as usize) << 8) | (low as usize);
      if target >= offset {
        return false;
      }
      jump_count += 1;
      if jump_count > MAX_PTR_JUMP {
        return false;
      }
      offset = target;
      continue;
    }
    if tag != 0 {
      return false;
    }

    let label_len = len_byte as usize;
    let start = offset + 1;
    let Some(end) = start.checked_add(label_len) else {
      return false;
    };
    let Some(wire_label) = packet.get(start..end) else {
      return false;
    };
    let Some(expected) = label_iter.next() else {
      return false;
    };
    if !wire_label.eq_ignore_ascii_case(expected.as_bytes()) {
      return false;
    }
    offset = end;
  }
}
