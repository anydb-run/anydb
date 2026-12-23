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
  /// Converts this AnyDB block key into `hio_cache::BlockKey`.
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

  /// Encodes this key into a fixed 29-byte little-endian stack array for `RegionCache`.
  #[inline]
  #[must_use]
  pub const fn encode(self) -> [u8; BLOCK_KEY_LEN] {
    let mut out = [0_u8; BLOCK_KEY_LEN];
    self.encode_into(&mut out);
    out
  }

  /// Writes the 29-byte little-endian key representation directly into `dst` on the stack.
  #[inline]
  pub const fn encode_into(self, dst: &mut [u8; BLOCK_KEY_LEN]) {
    let shard = self.shard_id.to_le_bytes();
    let sst = self.sst_id.to_le_bytes();
    let off = self.block_off.to_le_bytes();
    let len = self.block_len.to_le_bytes();
    dst[0] = shard[0];
    dst[1] = shard[1];
    dst[2] = shard[2];
    dst[3] = shard[3];
    dst[4] = shard[4];
    dst[5] = shard[5];
    dst[6] = shard[6];
    dst[7] = shard[7];
    dst[8] = sst[0];
    dst[9] = sst[1];
    dst[10] = sst[2];
    dst[11] = sst[3];
    dst[12] = sst[4];
    dst[13] = sst[5];
    dst[14] = sst[6];
    dst[15] = sst[7];
    dst[16] = off[0];
    dst[17] = off[1];
    dst[18] = off[2];
    dst[19] = off[3];
    dst[20] = off[4];
    dst[21] = off[5];
    dst[22] = off[6];
    dst[23] = off[7];
    dst[24] = len[0];
    dst[25] = len[1];
    dst[26] = len[2];
    dst[27] = len[3];
    dst[28] = self.block_kind as u8;
  }

  /// Encodes this key into a 32-byte aligned stack slot without heap allocation.
  #[inline]
  #[must_use]
  pub const fn encode_padded(self) -> [u8; 32] {
    let mut out = [0_u8; 32];
    let raw = self.encode();
    let mut idx = 0;
    while idx < BLOCK_KEY_LEN {
      out[idx] = raw[idx];
      idx += 1;
    }
    out
  }
}

impl From<BlockKey> for HioBlockKey {
  #[inline]
  fn from(key: BlockKey) -> Self {
    key.to_hio()
  }
}
