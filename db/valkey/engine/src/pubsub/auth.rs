//! Channel and pattern authorization enforced against tenant `Access` grants.

use core::result::Result as CoreResult;

use super::hub::PubSubError;
use crate::Access;

/// Extracts the leading unescaped literal prefix of a glob pattern before the
/// first unescaped `*`, `?`, or `[`.
///
/// A trailing backslash matches a literal `\` in `byte_wild::glob_match` and is
/// preserved verbatim.
#[must_use]
pub fn pattern_literal_prefix(pattern: &[u8]) -> Vec<u8> {
  let mut prefix = Vec::new();
  let mut idx = 0;
  while let Some(&byte) = pattern.get(idx) {
    match byte {
      b'*' | b'?' | b'[' => break,
      b'\\' => {
        if let Some(&escaped) = pattern.get(idx + 1) {
          prefix.push(escaped);
          idx += 2;
        } else {
          prefix.push(b'\\');
          idx += 1;
        }
      }
      literal => {
        prefix.push(literal);
        idx += 1;
      }
    }
  }
  prefix
}

/// Returns whether `access` allows observing `channel`.
#[inline]
#[must_use]
pub fn channel_visible(access: &Access, channel: &[u8]) -> bool {
  access.read && channel.starts_with(&access.prefix)
}

/// Returns whether `access` allows observing a pattern subscription.
#[inline]
#[must_use]
pub fn pattern_visible(access: &Access, pattern: &[u8]) -> bool {
  if !access.read {
    return false;
  }
  if access.prefix.is_empty() {
    return true;
  }
  pattern_literal_prefix(pattern).starts_with(&access.prefix)
}

/// Validates read authorization for an exact channel.
pub fn check_channel_read(access: &Access, channel: &[u8]) -> CoreResult<(), PubSubError> {
  if channel_visible(access, channel) {
    Ok(())
  } else {
    Err(PubSubError::Denied)
  }
}

/// Validates publish authorization for an exact channel.
pub fn check_channel_publish(access: &Access, channel: &[u8]) -> CoreResult<(), PubSubError> {
  if access.write && channel.starts_with(&access.prefix) {
    Ok(())
  } else {
    Err(PubSubError::Denied)
  }
}

/// Validates read authorization for a `PSUBSCRIBE` glob pattern.
///
/// When `access.prefix` is non-empty, the pattern's unescaped literal prefix
/// must start with `access.prefix` so callers cannot subscribe to `*` and probe
/// channels outside their grant. Delivery re-checks the concrete channel name
/// against the subscriber's prefix as defense in depth.
pub fn check_pattern_read(access: &Access, pattern: &[u8]) -> CoreResult<(), PubSubError> {
  if pattern_visible(access, pattern) {
    Ok(())
  } else {
    Err(PubSubError::Denied)
  }
}
