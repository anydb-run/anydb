//! `CLIENT_CONNECT_ATTRS` decoding and the shared host pattern matcher.
//!
//! The glob and CIDR rules live in `anydb_mariadb_sysview`, where the virtual
//! dictionaries also filter `mysql.user` rows by peer host. This module keeps
//! the listener-facing re-export and the connection attribute decoder.

use core::str::from_utf8;

pub use anydb_mariadb_sysview::host_match;

/// Key of the tenant connection attribute used by every protocol front end.
pub const TENANT_ATTR: &str = "_tenant";

/// Reads one connection attribute value out of the raw `CLIENT_CONNECT_ATTRS`
/// payload.
///
/// The payload is a sequence of length-encoded key/value string pairs. A
/// malformed length or a missing key yields `None`, so a corrupt attribute
/// blob can never route a login to a tenant.
#[must_use]
pub fn connect_attr<'a>(raw: &'a [u8], key: &str) -> Option<&'a str> {
  let mut pos = 0_usize;
  while pos < raw.len() {
    let (name_len, next) = lenenc(raw, pos)?;
    let name_end = next.checked_add(name_len)?;
    let name = from_utf8(raw.get(next..name_end)?).ok()?;
    pos = name_end;
    let (value_len, next) = lenenc(raw, pos)?;
    let value_end = next.checked_add(value_len)?;
    let value = from_utf8(raw.get(next..value_end)?).ok()?;
    pos = value_end;
    if name == key {
      return Some(value);
    }
  }
  None
}

/// Decodes one length-encoded integer and returns it with the next offset.
fn lenenc(raw: &[u8], pos: usize) -> Option<(usize, usize)> {
  let first = *raw.get(pos)?;
  match first {
    0x00..=0xfa => Some((usize::from(first), pos + 1)),
    0xfc => {
      let end = pos.checked_add(3)?;
      let raw = raw.get(pos + 1..end)?;
      Some((usize::from(u16::from_le_bytes([raw[0], raw[1]])), end))
    }
    0xfd => {
      let end = pos.checked_add(4)?;
      let raw = raw.get(pos + 1..end)?;
      let value = u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]);
      Some((usize::try_from(value).ok()?, end))
    }
    0xfe => {
      let end = pos.checked_add(9)?;
      let raw = raw.get(pos + 1..end)?;
      let value = u64::from_le_bytes([
        raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
      ]);
      Some((usize::try_from(value).ok()?, end))
    }
    _ => None,
  }
}
