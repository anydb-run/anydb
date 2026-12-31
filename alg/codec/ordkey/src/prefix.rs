//! Exact half-open prefix upper bounds and immediate key successors.

use alloc::vec::Vec;

use crate::{bytes::encode_bytes_prefix, simd::last_non_byte};

/// Computes the exact smallest byte slice strictly greater than every slice
/// starting with `prefix`.
///
/// Returns `None` when `prefix` is empty or consists exclusively of `0xFF`
/// bytes (no finite byte-slice successor exists).
pub fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
  let mut out = Vec::new();
  if prefix_end_into(prefix, &mut out) {
    Some(out)
  } else {
    None
  }
}

/// Writes the exact exclusive upper bound of `prefix` into `out` (clearing `out` first).
///
/// Returns `false` and leaves `out` empty when no finite successor exists.
pub fn prefix_end_into(prefix: &[u8], out: &mut Vec<u8>) -> bool {
  out.clear();
  let Some(pos) = last_non_byte(prefix, u8::MAX) else {
    return false;
  };
  out.reserve(pos + 1);
  out.extend_from_slice(&prefix[..pos]);
  out.push(prefix[pos] + 1);
  true
}

/// Replaces `prefix` with its exact exclusive upper bound in place without allocating.
///
/// Returns `false` and leaves `prefix` unchanged when `prefix` is empty or all-`0xFF`.
pub fn prefix_end_in_place(prefix: &mut Vec<u8>) -> bool {
  let Some(pos) = last_non_byte(prefix, u8::MAX) else {
    return false;
  };
  prefix[pos] += 1;
  prefix.truncate(pos + 1);
  true
}

/// Returns the immediate lexicographical successor of `key` (`key || 0x00`).
///
/// Always produces a strictly greater key, including when `key` ends in `0xFF`,
/// so paginated range scans can safely advance past the last returned key.
pub fn next_key(key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(key.len() + 1);
  out.extend_from_slice(key);
  out.push(0);
  out
}

/// Computes the exact half-open `[start, end)` range covering every key whose
/// tuple starts with `head` followed by an encoded byte field beginning with
/// `byte_prefix`.
///
/// Useful for S3 `ListObjectsV2` delimiter `CommonPrefixes` skip-scans in
/// `O(K log N)` seeks without scanning keys inside skipped subtrees.
/// Returns `None` when no finite exclusive upper bound exists.
pub fn bytes_prefix_bounds(head: &[u8], byte_prefix: &[u8]) -> Option<(Vec<u8>, Vec<u8>)> {
  let mut start = Vec::with_capacity(head.len() + byte_prefix.len());
  start.extend_from_slice(head);
  encode_bytes_prefix(byte_prefix, &mut start);
  let end = prefix_end(&start)?;
  Some((start, end))
}
