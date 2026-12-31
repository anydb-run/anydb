use core::{
  ptr,
  sync::atomic::{Ordering, compiler_fence},
};

/// Number of `u64` words in one 1024-byte memory block.
pub(crate) const BLOCK_WORD: usize = 128;

/// Size of one memory block in bytes.
pub(crate) const BLOCK_BYTE: usize = BLOCK_WORD * 8;

/// Single 1024-byte memory block aligned as 128 `u64` words.
pub(crate) type Block = [u64; BLOCK_WORD];

/// Length of the fixed salted binary hash in bytes (`1 + 16 + 32`).
pub const HASH_LEN: usize = 49;

/// Length of the random salt in bytes.
pub const SALT_LEN: usize = 16;

/// Length of the derived authentication tag in bytes.
pub const TAG_LEN: usize = 32;

/// Fixed 49-byte salted password hash layout: `ver[1] || salt[16] || tag[32]`.
pub type PwHash = [u8; HASH_LEN];

/// Default hybrid DRS+BRG tier: 4096 blocks (4 MiB), 3 passes.
pub const VER_V1: u8 = 1;

/// High-sensitivity hybrid DRS+BRG tier: 16384 blocks (16 MiB), 3 passes.
pub const VER_V2: u8 = 2;

/// Pure data-independent DRS+BRG tier: 4096 blocks (4 MiB), 3 passes.
pub const VER_V1_IMHF: u8 = 0x81;

pub(crate) const N_V1: usize = 4096;
pub(crate) const N_V2: usize = 16384;
pub(crate) const N_V1_IMHF: usize = 4096;

pub(crate) const PASS_V1: u32 = 3;
pub(crate) const PASS_V2: u32 = 3;
pub(crate) const PASS_V1_IMHF: u32 = 3;

/// Static parameter tier mapped from a single version byte.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Param {
  pub ver: u8,
  pub n_block: usize,
  pub pass_n: u32,
  pub data_dependent: bool,
}

/// Resolves a version byte into its compile-time parameter tier.
#[inline]
pub(crate) const fn resolve(ver: u8) -> Option<Param> {
  match ver {
    VER_V1 => Some(Param {
      ver: VER_V1,
      n_block: N_V1,
      pass_n: PASS_V1,
      data_dependent: true,
    }),
    VER_V2 => Some(Param {
      ver: VER_V2,
      n_block: N_V2,
      pass_n: PASS_V2,
      data_dependent: true,
    }),
    VER_V1_IMHF => Some(Param {
      ver: VER_V1_IMHF,
      n_block: N_V1_IMHF,
      pass_n: PASS_V1_IMHF,
      data_dependent: false,
    }),
    _ => None,
  }
}

/// Reusable, auto-zeroizing memory matrix for `N` 1024-byte blocks.
pub struct Scratch<const N: usize> {
  pub(crate) buf: Vec<Block>,
}

impl<const N: usize> Scratch<N> {
  /// Allocates a zero-initialized scratch buffer holding `N` blocks.
  #[must_use]
  pub fn new() -> Self {
    Self {
      buf: vec![[0u64; BLOCK_WORD]; N],
    }
  }

  /// Overwrites every word with zero using volatile stores and a compiler fence.
  pub fn zeroize(&mut self) {
    for block in &mut self.buf {
      for word in block {
        // SAFETY: `word` is a valid, aligned, uniquely borrowed `&mut u64`.
        unsafe {
          ptr::write_volatile(word, 0);
        }
      }
    }
    compiler_fence(Ordering::SeqCst);
  }
}

impl<const N: usize> Default for Scratch<N> {
  fn default() -> Self {
    Self::new()
  }
}

impl<const N: usize> Drop for Scratch<N> {
  fn drop(&mut self) {
    self.zeroize();
  }
}
