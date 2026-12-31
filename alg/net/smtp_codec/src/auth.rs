//! RFC 4616 SASL `AUTH PLAIN` and base64 token decoders.

use alloc::{borrow::ToOwned, string::String, vec::Vec};
use core::str;

/// Maximum accepted base64 SASL token length in bytes (bounds decode allocation to <= 3 KiB).
pub const MAX_AUTH_B64_LEN: usize = 4096;

/// Decodes an RFC 4616 `AUTH PLAIN` payload (`base64(authzid\0authcid\0passwd)`).
///
/// Proxy login (`authzid` non-empty and different from `authcid`) is rejected.
pub fn decode_auth_plain(encoded: &str) -> Option<(String, Vec<u8>)> {
  let decoded = decode_b64_raw(encoded)?;
  let mut iter = decoded.splitn(3, |&b| b == 0);
  let authzid = iter.next()?;
  let authcid = iter.next()?;
  let passwd = iter.next()?;
  if authcid.is_empty() || (!authzid.is_empty() && authzid != authcid) {
    return None;
  }
  let user = str::from_utf8(authcid).ok()?.to_owned();
  Some((user, passwd.to_vec()))
}

/// Decodes a bounded standard base64 token with surrounding ASCII whitespace stripped.
pub fn decode_b64_raw(encoded: &str) -> Option<Vec<u8>> {
  if encoded.len() > MAX_AUTH_B64_LEN {
    return None;
  }
  let trimmed = encoded.trim();
  if trimmed.is_empty() {
    return None;
  }
  byte_b64::decode(trimmed.as_bytes()).ok()
}
