//! `CLIENT_CONNECT_ATTRS` decoding and the shared host pattern matcher.
//!
//! The glob and CIDR rules live in `anydb_mariadb_sysview`, where the virtual
//! dictionaries also filter `mysql.user` rows by peer host. This module keeps
//! the listener-facing re-export and the connection attribute decoder.

use core::str::from_utf8;

use anydb_mariadb_proto::buf::{Reader, read_lenenc_int};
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
  let mut r = Reader::new(raw);
  while r.remaining() > 0 {
    let name_len = usize::try_from(read_lenenc_int(&mut r).ok()?).ok()?;
    let name = from_utf8(r.take(name_len).ok()?).ok()?;
    let value_len = usize::try_from(read_lenenc_int(&mut r).ok()?).ok()?;
    let value = from_utf8(r.take(value_len).ok()?).ok()?;
    if name == key {
      return Some(value);
    }
  }
  None
}
