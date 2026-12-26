//! Byte accounting helper for Tier-2 sidecar rows.
//!
//! Storage billing operates on database-level in-memory deltas (`owner: None`)
//! without persisting separate per-row ownership keys in the KV store. For a Tier-2
//! sidecar row, such as a GIN posting/document row or an HNSW graph/mapping
//! row, the billed width is its encoded physical key bytes plus value bytes.

/// Encoded logical bytes of one physical sidecar key/value pair.
///
/// The count is the exact physical key width plus the physical value width,
/// which covers node payloads, edge lists, vectors and their encoding metadata.
#[must_use]
pub fn sidecar_object_byte(key: &[u8], value: &[u8]) -> u64 {
  let byte = key.len().saturating_add(value.len());
  u64::try_from(byte).unwrap_or(u64::MAX)
}
