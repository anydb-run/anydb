use crate::{
  backend::aes128::Aes128,
  const_fn::{M_CTR, STREAM_FIN, STREAM_KEY},
  state::BLOCK_LEN,
};

/// CTR keystream block generator implemented by scalar, 8-lane 128-bit, and wide VAES backends.
pub(crate) trait CtrKernel: Copy {
  /// Generates or XORs keystream blocks for `buf`.
  ///
  /// # Safety
  ///
  /// Caller must satisfy target features required by `Self`, and `buf.len()` must be a multiple of [`BLOCK_LEN`].
  unsafe fn ctr<const XOR: bool>(self, root: &[u8; 32], blk: u64, buf: &mut [u8]);
}

/// Derives 3 vector AES-CTR round keys from the 256-bit root digest.
#[inline(always)]
pub(crate) unsafe fn split_root<L: Aes128>(ctx: L, root: &[u8; 32]) -> [L::V; 3] {
  // SAFETY: caller satisfies target features and root holds 32 bytes.
  unsafe {
    let r0 = ctx.ld(root.as_ptr());
    let r1 = ctx.ld(root.as_ptr().add(BLOCK_LEN));
    let k_stream = ctx.ld(STREAM_KEY.as_ptr());
    let rk0 = ctx.xor(r0, ctx.r1_zero(r1, k_stream));
    let rk1 = ctx.xor(r1, ctx.ld(STREAM_FIN.as_ptr()));
    let rk2 = ctx.xor(r0, k_stream);
    [rk0, rk1, rk2]
  }
}

/// Generates or XORs trailing 16-byte AES-CTR keystream blocks one block at a time.
#[inline(always)]
pub(crate) unsafe fn ctr_1x128<L: Aes128, const XOR: bool>(
  ctx: L,
  rk_li: &[L::V; 3],
  mut blk: u64,
  mut ptr: *mut u8,
  mut rem: usize,
) {
  debug_assert!(rem.is_multiple_of(BLOCK_LEN));
  // SAFETY: caller satisfies target features and ptr holds rem writable/readable bytes.
  unsafe {
    while rem >= BLOCK_LEN {
      let c = ctx.pair_v(blk, blk.wrapping_mul(M_CTR));
      ctx.ctr_3r_n::<1, XOR>(rk_li, [c], ptr);
      ptr = ptr.add(BLOCK_LEN);
      rem -= BLOCK_LEN;
      blk = blk.wrapping_add(1);
    }
  }
}
