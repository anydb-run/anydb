//! Reusable instance-scoped subkey prefix and header codecs for collections.

use super::inline_pack::ENC_OUTLINE;
use crate::{Failure, Result};

/// Fixed collection header body: 1-byte `ENC_OUTLINE` + 16-byte instance id + 8-byte element count.
pub(super) const INSTANCE_HEAD_LEN: usize = 25;
pub(crate) const INSTANCE_ID_LEN: usize = 16;
/// Domain byte separating hash field subkeys from ordinary user keys.
pub(crate) const HASH_SUBKEY_TAG: u8 = b'H';
/// High bit of the encoded `len` word marking hashes that may have `b'E'` field TTL sidecars.
pub(super) const INSTANCE_FLAG_FIELD_TTL: u64 = 1_u64 << 63;
/// Mask extracting the element count from the encoded `len` word.
pub(super) const INSTANCE_LEN_MASK: u64 = !INSTANCE_FLAG_FIELD_TTL;

/// Live metadata for an instance-backed collection stored in the main key value.
#[derive(Clone, Copy)]
pub(super) struct InstanceHead {
  pub(super) expiry: u64,
  pub(super) instance: u128,
  pub(super) len: u64,
  pub(super) has_field_ttl: bool,
}

/// Builds the key prefix shared by every subkey of one collection instance.
pub(super) fn instance_subkey_prefix(key: &[u8], domain_tag: u8, instance: u128) -> Vec<u8> {
  // Embed the live instance id so stale subkeys from a deleted, overwritten,
  // or expired collection never shadow a rebuilt instance. Retired subkeys
  // remain inside the key's generation range for bounded reclaim.
  let mut out = Vec::with_capacity(key.len() + 1 + INSTANCE_ID_LEN);
  out.extend_from_slice(key);
  out.push(domain_tag);
  out.extend_from_slice(&instance.to_le_bytes());
  out
}

/// Builds a concrete subkey inside one collection instance.
pub(super) fn instance_subkey(
  key: &[u8],
  domain_tag: u8,
  instance: u128,
  suffix: &[u8],
) -> Vec<u8> {
  let mut out = instance_subkey_prefix(key, domain_tag, instance);
  out.extend_from_slice(suffix);
  out
}

/// Returns the smallest byte key strictly greater than `key`, if one exists.
pub(super) fn after_key(key: &[u8]) -> Option<Vec<u8>> {
  let mut out = key.to_vec();
  let pos = out.iter().rposition(|&b| b != u8::MAX)?;
  out[pos] += 1;
  out.truncate(pos + 1);
  Some(out)
}

/// Exclusive upper bound for scanning keys that start with `prefix`.
pub(super) fn prefix_end(prefix: &[u8]) -> Vec<u8> {
  after_key(prefix).unwrap_or_default()
}

/// Encodes the fixed-size instance header body with optional hash field-TTL flag.
pub(super) fn encode_instance_head(
  instance: u128,
  len: u64,
  has_field_ttl: bool,
) -> Result<Vec<u8>> {
  if len >= INSTANCE_FLAG_FIELD_TTL {
    return Err(Failure::Storage);
  }
  let packed = if has_field_ttl {
    len | INSTANCE_FLAG_FIELD_TTL
  } else {
    len
  };
  let mut out = Vec::with_capacity(INSTANCE_HEAD_LEN);
  out.push(ENC_OUTLINE);
  out.extend_from_slice(&instance.to_le_bytes());
  out.extend_from_slice(&packed.to_le_bytes());
  Ok(out)
}

/// Decodes the fixed-size instance header body, returning `(instance, len, has_field_ttl)`.
pub(crate) fn decode_instance_head_ext(body: &[u8]) -> Result<(u128, u64, bool)> {
  if body.len() != INSTANCE_HEAD_LEN || body[0] != ENC_OUTLINE {
    return Err(Failure::Storage);
  }
  let instance = u128::from_le_bytes(
    body[1..1 + INSTANCE_ID_LEN]
      .try_into()
      .map_err(|_| Failure::Storage)?,
  );
  let raw_len = u64::from_le_bytes(
    body[1 + INSTANCE_ID_LEN..]
      .try_into()
      .map_err(|_| Failure::Storage)?,
  );
  Ok((
    instance,
    raw_len & INSTANCE_LEN_MASK,
    (raw_len & INSTANCE_FLAG_FIELD_TTL) != 0,
  ))
}

/// Decodes the fixed-size instance header body, returning `(instance, len)`.
pub(super) fn decode_instance_head(body: &[u8]) -> Result<(u128, u64)> {
  let (instance, len, _) = decode_instance_head_ext(body)?;
  Ok((instance, len))
}
