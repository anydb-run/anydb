//! Explicit 29-byte cache key identifying one fine-grained block (4 KiB - 64 KiB).

/// Encoded byte length of one [`BlockKey`] (`8 + 8 + 8 + 4 + 1`).
pub const BLOCK_KEY_LEN: usize = 29;

/// Logical category of a cached block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum BlockKind {
  /// User data block.
  Data = 0,
  /// Block index / fence pointer block.
  Index = 1,
  /// Bloom / xor filter block.
  Filter = 2,
  /// Footer or metadata block.
  Meta = 3,
}

/// Cache key uniquely addressing one exact byte range inside an object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(C)]
pub struct BlockKey {
  /// Owning shard or partition identifier.
  pub shard_id: u64,
  /// Immutable object identifier.
  pub obj_id: u64,
  /// Exact byte offset within the object.
  pub block_off: u64,
  /// Exact block byte length.
  pub block_len: u32,
  /// Block category tag.
  pub block_kind: BlockKind,
}

impl BlockKey {
  /// Encodes this key into a fixed 29-byte little-endian array for `RegionCache`.
  #[inline]
  #[must_use]
  pub fn encode(self) -> [u8; BLOCK_KEY_LEN] {
    let mut out = [0_u8; BLOCK_KEY_LEN];
    out[0..8].copy_from_slice(&self.shard_id.to_le_bytes());
    out[8..16].copy_from_slice(&self.obj_id.to_le_bytes());
    out[16..24].copy_from_slice(&self.block_off.to_le_bytes());
    out[24..28].copy_from_slice(&self.block_len.to_le_bytes());
    out[28] = self.block_kind as u8;
    out
  }
}
