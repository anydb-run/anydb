//! Durable per-object ownership records used by exact storage billing.
//!
//! One record lives beside its object key under a domain byte outside every
//! table range, so user scans and physical range cleanup never observe it. For
//! a base row the value carries the durable holder and the encoded row bytes
//! plus all maintained secondary-index entries written through `TableStore`.
//! For a Tier-2 sidecar row, such as a GIN posting/document row or an HNSW
//! graph/mapping row, the object key is the physical sidecar key and the byte
//! count is exactly its encoded key bytes plus value bytes.
//!
//! Shared sidecar rows follow a deterministic first-creator ownership rule:
//! the first committed holder of a physical sidecar key keeps that key until
//! the key disappears, even when another holder updates or merges its value.
//! A sidecar row is never split across holders or charged twice; when its last
//! contribution disappears the original holder emits a `before -> None`
//! transition and the owner record is removed.
//!
//! Newly created sidecar prefixes start with a zero-baseline calibration marker
//! written by the creation transaction, so the first committed write only
//! accounts the keys it touches. Legacy prefixes missing that marker are
//! calibrated outside user commit by bounded background shards whose scan,
//! owner read and owner write share one transaction `start_ts`.

use crate::txn::types::UsageHolder;

/// Domain byte separating owner records from table and catalog keys.
pub const USAGE_OWNER_PREFIX: u8 = b'u';

/// Record value width: owner identifier plus encoded logical bytes.
const OWNER_RECORD_LEN: usize = 16;

/// Secondary tag placing a sidecar calibration marker beside the owner domain.
///
/// Table and index keys always start with the table prefix byte, so a `0x00`
/// byte after the owner domain can never collide with an owner record.
pub const USAGE_SIDECAR_MARKER_TAG: u8 = 0x00;

/// Durable value of one calibrated sidecar prefix marker.
pub const USAGE_SIDECAR_MARKER_VALUE: [u8; 1] = [1];

/// Key of the durable owner record beside one physical row key.
#[must_use]
pub fn usage_owner_key(row_key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(1 + row_key.len());
  out.push(USAGE_OWNER_PREFIX);
  out.extend_from_slice(row_key);
  out
}

/// Prefix covering every owner record of one row-prefix scope.
#[must_use]
pub fn usage_owner_prefix(row_prefix: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(1 + row_prefix.len());
  out.push(USAGE_OWNER_PREFIX);
  out.extend_from_slice(row_prefix);
  out
}

/// Key of the durable calibration marker of one sidecar index prefix.
#[must_use]
pub fn usage_sidecar_marker_key(prefix: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(2 + prefix.len());
  out.push(USAGE_OWNER_PREFIX);
  out.push(USAGE_SIDECAR_MARKER_TAG);
  out.extend_from_slice(prefix);
  out
}

/// Encoded logical bytes of one physical sidecar key/value pair.
///
/// The count is the exact physical key width plus the physical value width,
/// which covers node payloads, edge lists, vectors and their encoding metadata
/// without sharing bytes between two holders.
#[must_use]
pub fn sidecar_object_byte(key: &[u8], value: &[u8]) -> u64 {
  let byte = key.len().saturating_add(value.len());
  u64::try_from(byte).unwrap_or(u64::MAX)
}

/// Whether `key` is one physical GIN sidecar row under `prefix`.
///
/// A GIN index shares its physical prefix with the regular secondary-index
/// entries `TableStore` maintains, so a bare tag test would charge those row
/// entries twice. The family tags and their fixed layouts are checked here:
/// chunk `0x00`, document `0x02`, handle `0x03`, delta `0x04` and document
/// vector `0x06`. Tags `0x01` and `0x05` are scan bounds, never stored rows.
#[must_use]
pub fn is_gin_sidecar_key(prefix: &[u8], key: &[u8]) -> bool {
  let Some(body) = key.strip_prefix(prefix) else {
    return false;
  };
  let Some((&tag, rest)) = body.split_first() else {
    return false;
  };
  match tag {
    0x00 => rest.len() >= 7 && rest[rest.len() - 7] == 0x01,
    0x02 | 0x06 => rest.len() == 8,
    0x03 => rest.len() >= 2 && rest[0] <= 1,
    0x04 => rest.len() >= 16 && rest[0] == 1 && rest[rest.len() - 15] == 0x01,
    _ => false,
  }
}

/// Whether `key` is one physical HNSW sidecar row under `prefix`.
///
/// Graph adjacency, vectors, tombstones, pending queue, metadata, state,
/// handle mapping and reverse mapping share the index prefix with regular
/// secondary entries, so the family tags are checked here as well.
#[must_use]
pub fn is_hnsw_sidecar_key(prefix: &[u8], key: &[u8]) -> bool {
  let Some(body) = key.strip_prefix(prefix) else {
    return false;
  };
  body
    .first()
    .is_some_and(|tag| matches!(tag, b'a' | b'v' | b'd' | b'q' | b'm' | b's' | b'h' | b'r'))
}

/// Encodes one owner record. Zero owner means the unassigned holder.
#[must_use]
pub fn encode_usage_owner(owner: Option<u64>, byte: u64) -> [u8; OWNER_RECORD_LEN] {
  let mut out = [0_u8; OWNER_RECORD_LEN];
  out[..8].copy_from_slice(&owner.unwrap_or(0).to_be_bytes());
  out[8..].copy_from_slice(&byte.to_be_bytes());
  out
}

/// Decodes one owner record, returning `None` for a malformed width.
#[must_use]
pub fn decode_usage_owner(raw: &[u8]) -> Option<UsageHolder> {
  if raw.len() != OWNER_RECORD_LEN {
    return None;
  }
  let mut owner = [0_u8; 8];
  owner.copy_from_slice(&raw[..8]);
  let mut byte = [0_u8; 8];
  byte.copy_from_slice(&raw[8..]);
  let owner = u64::from_be_bytes(owner);
  Some(UsageHolder {
    owner: (owner != 0).then_some(owner),
    byte: u64::from_be_bytes(byte),
  })
}
