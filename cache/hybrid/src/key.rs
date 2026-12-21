//! Explicit 29-byte cache key identifying one fine-grained SST block (4 KiB - 64 KiB).

/// Encoded byte length of one [`BlockKey`] (`8 + 8 + 8 + 4 + 1`).
pub const BLOCK_KEY_LEN: usize = 29;

/// Logical category of a cached SST block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum BlockKind {
  /// User data block.
  Data = 1,
  /// Block index / fence pointer block.
  Index = 2,
  /// Bloom / xor filter block.
  Filter = 3,
  /// SST footer or metadata block.
  Meta = 4,
}

/// Cache key uniquely addressing one exact byte range inside an SST object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlockKey {
  /// Owning shard identifier.
  pub shard_id: u64,
  /// Immutable SST object identifier.
  pub sst_id: u64,
  /// Exact byte offset within the SST object.
  pub block_off: u64,
  /// Exact block byte length (avoids 4 MiB chunk amplification).
  pub block_len: u32,
  /// Block category tag.
  pub block_kind: BlockKind,
}

impl BlockKey {
  /// Encodes this key into a fixed 29-byte little-endian array for `RegionCache`.
  pub fn encode(self) -> [u8; BLOCK_KEY_LEN] {
    let mut out = [0_u8; BLOCK_KEY_LEN];
    out[0..8].copy_from_slice(&self.shard_id.to_le_bytes());
    out[8..16].copy_from_slice(&self.sst_id.to_le_bytes());
    out[16..24].copy_from_slice(&self.block_off.to_le_bytes());
    out[24..28].copy_from_slice(&self.block_len.to_le_bytes());
    out[28] = self.block_kind as u8;
    out
  }
}
