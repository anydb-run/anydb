//! Explicit 29-byte cache key identifying one fine-grained SST block.

use hio_cache::{BLOCK_KEY_LEN, BlockKey as HioBlockKey, BlockKind};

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
  /// Converts this AnyDB block key into `hio::cache::BlockKey`.
  #[inline]
  pub const fn to_hio(self) -> HioBlockKey {
    HioBlockKey {
      shard_id: self.shard_id,
      obj_id: self.sst_id,
      block_off: self.block_off,
      block_len: self.block_len,
      block_kind: self.block_kind,
    }
  }

  /// Encodes this key into a fixed 29-byte little-endian array for `RegionCache`.
  #[inline]
  pub fn encode(self) -> [u8; BLOCK_KEY_LEN] {
    self.to_hio().encode()
  }
}

impl From<BlockKey> for HioBlockKey {
  #[inline]
  fn from(key: BlockKey) -> Self {
    key.to_hio()
  }
}
