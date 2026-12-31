//! Wildcard cache-key encoding shared by the TLS source table and SNI resolver.

use core::str::from_utf8;

/// Suffix of synthetic cache keys representing wildcard entries inside `CertStore`.
const WILD_KEY_SUFFIX: &str = ".wild.hio.invalid";

/// Maximum decimal digits a wildcard identifier occupies.
const DECIMAL_U64_LEN: usize = 20;

/// Builds the synthetic cache key for wildcard identifier `id`.
///
/// The identifier is rendered into a stack buffer of ASCII digits, so building
/// a wildcard key never touches the formatting machinery.
#[inline]
pub(crate) fn wild_cache_key(id: u64) -> Box<str> {
  let mut digits = [b'0'; DECIMAL_U64_LEN];
  let mut start = digits.len();
  let mut rem = id;
  loop {
    start -= 1;
    let digit = rem % 10;
    digits[start] = match u8::try_from(digit) {
      Ok(value) => b'0' + value,
      Err(_) => b'0',
    };
    rem /= 10;
    if rem == 0 {
      break;
    }
  }
  let text = match from_utf8(&digits[start..]) {
    Ok(text) => text,
    Err(_) => return Box::from(""),
  };
  let mut key = String::with_capacity(1 + text.len() + WILD_KEY_SUFFIX.len());
  key.push('w');
  key.push_str(text);
  key.push_str(WILD_KEY_SUFFIX);
  key.into_boxed_str()
}

/// Extracts the wildcard identifier from a synthetic cache key, if present.
#[inline]
pub(crate) fn parse_wild_id(key: &str) -> Option<u64> {
  let prefix = key.strip_suffix(WILD_KEY_SUFFIX)?;
  let digits = prefix.strip_prefix('w')?;
  digits.parse::<u64>().ok()
}
