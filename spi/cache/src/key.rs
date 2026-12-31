//! Fixed 29-byte key identifying one fine-grained SST block.

use anydb_spi_type::ShardId;

use crate::error::{CacheErr, CacheResult};

/// Maximum allowed cached block size in bytes (64 KiB).
pub const MAX_BLOCK_BYTE: u32 = 65536;

/// Encoded byte length of [`BlockKey`] (`8 + 8 + 8 + 4 + 1`).
pub const BLOCK_KEY_LEN: usize = 29;

/// Logical category of a cached SST block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum BlockKind {
  /// User data block.
  Data = 0,
  /// Block index or fence pointer block.
  Index = 1,
  /// Bloom or xor filter block.
  Filter = 2,
  /// Footer or metadata block.
  Meta = 3,
}

impl BlockKind {
  /// Converts a raw wire tag byte into a [`BlockKind`].
  #[inline]
  pub const fn from_tag(tag: u8) -> Option<Self> {
    match tag {
      0 => Some(Self::Data),
      1 => Some(Self::Index),
      2 => Some(Self::Filter),
      3 => Some(Self::Meta),
      _ => None,
    }
  }
}

/// Cache key uniquely addressing one exact byte range inside an SST object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlockKey {
  /// Owning shard identifier.
  pub shard: ShardId,
  /// Immutable SST object identifier.
  pub sst_id: u64,
  /// Exact byte offset within the SST object.
  pub block_off: u64,
  /// Exact block byte length (must be in `1..=MAX_BLOCK_BYTE`).
  pub block_len: u32,
  /// Block category tag.
  pub kind: BlockKind,
}

impl BlockKey {
  /// Validates that `block_len` is non-zero and at most [`MAX_BLOCK_BYTE`].
  #[inline]
  pub const fn validate_block_len(self) -> CacheResult<()> {
    if self.block_len == 0 || self.block_len > MAX_BLOCK_BYTE {
      return Err(CacheErr::BlockTooLarge {
        byte_len: self.block_len,
      });
    }
    Ok(())
  }

  /// Validates that `len` and `self.block_len` are both in `1..=MAX_BLOCK_BYTE` and match.
  #[inline]
  pub const fn validate_payload_len(self, len: usize) -> CacheResult<()> {
    if len == 0 || len > MAX_BLOCK_BYTE as usize {
      let clamped = if len > u32::MAX as usize {
        u32::MAX
      } else {
        len as u32
      };
      return Err(CacheErr::BlockTooLarge { byte_len: clamped });
    }
    if self.block_len == 0 || self.block_len > MAX_BLOCK_BYTE {
      return Err(CacheErr::BlockTooLarge {
        byte_len: self.block_len,
      });
    }
    if len != self.block_len as usize {
      return Err(CacheErr::InvalidKey);
    }
    Ok(())
  }

  /// Encodes this key into a fixed 29-byte little-endian array.
  #[inline]
  #[must_use]
  pub fn encode(self) -> [u8; BLOCK_KEY_LEN] {
    let mut out = [0_u8; BLOCK_KEY_LEN];
    out[0..8].copy_from_slice(&self.shard.0.to_le_bytes());
    out[8..16].copy_from_slice(&self.sst_id.to_le_bytes());
    out[16..24].copy_from_slice(&self.block_off.to_le_bytes());
    out[24..28].copy_from_slice(&self.block_len.to_le_bytes());
    out[28] = self.kind as u8;
    out
  }

  /// Decodes a fixed 29-byte little-endian array into a [`BlockKey`].
  #[inline]
  pub fn decode(raw: &[u8; BLOCK_KEY_LEN]) -> CacheResult<Self> {
    let shard = u64::from_le_bytes([
      raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
    ]);
    let sst_id = u64::from_le_bytes([
      raw[8], raw[9], raw[10], raw[11], raw[12], raw[13], raw[14], raw[15],
    ]);
    let block_off = u64::from_le_bytes([
      raw[16], raw[17], raw[18], raw[19], raw[20], raw[21], raw[22], raw[23],
    ]);
    let block_len = u32::from_le_bytes([raw[24], raw[25], raw[26], raw[27]]);
    let kind = BlockKind::from_tag(raw[28]).ok_or(CacheErr::InvalidKey)?;
    Ok(Self {
      shard: ShardId::new(shard),
      sst_id,
      block_off,
      block_len,
      kind,
    })
  }
}
