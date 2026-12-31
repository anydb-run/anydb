#[cfg(target_arch = "aarch64")]
use crate::const_fn::hide_ptr;
use crate::{
  backend::{
    aes128::Aes128,
    ctr::{ctr_1x128, split_root},
  },
  const_fn::{CTR_STEP_LI, M_CTR},
  state::BLOCK_LEN,
};

/// Generates or XORs 16-byte AES-CTR keystream blocks across 8 / 4 / 2 SIMD lanes plus 16B tail.
#[inline(always)]
pub(crate) unsafe fn ctr_8x128<L: Aes128, const XOR: bool>(
  ctx: L,
  root: &[u8; 32],
  mut blk: u64,
  buf: &mut [u8],
) {
  debug_assert!(buf.len().is_multiple_of(BLOCK_LEN));
  // SAFETY: caller satisfies target features, buf is valid for buf.len() bytes, and buf.len() is a multiple of BLOCK_LEN.
  unsafe {
    let rk_li = split_root(ctx, root);
    let mut ptr = buf.as_mut_ptr();
    let mut rem = buf.len();

    if rem >= 32 {
      let mut c0 = ctx.pair_v(blk, blk.wrapping_mul(M_CTR));

      #[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
      {
        #[cfg(target_arch = "aarch64")]
        let (step1, step2, step4) = {
          let step_base = hide_ptr(CTR_STEP_LI.as_ptr().cast::<u8>());
          (
            ctx.ld(step_base.add(BLOCK_LEN)),
            ctx.ld(step_base.add(2 * BLOCK_LEN)),
            ctx.ld(step_base.add(4 * BLOCK_LEN)),
          )
        };
        #[cfg(target_arch = "x86_64")]
        let (step1, step2, step4) = (
          ctx.ld(CTR_STEP_LI[1].as_ptr()),
          ctx.ld(CTR_STEP_LI[2].as_ptr()),
          ctx.ld(CTR_STEP_LI[4].as_ptr()),
        );

        while rem >= 128 {
          let x0 = c0;
          let x1 = ctx.add_u64(x0, step1);
          let x2 = ctx.add_u64(x0, step2);
          let x3 = ctx.add_u64(x1, step2);
          let x4 = ctx.add_u64(x0, step4);
          let x5 = ctx.add_u64(x1, step4);
          let x6 = ctx.add_u64(x2, step4);
          let x7 = ctx.add_u64(x3, step4);
          c0 = ctx.add_u64(x4, step4);
          ctx.ctr_3r_n::<8, XOR>(&rk_li, [x0, x1, x2, x3, x4, x5, x6, x7], ptr);
          ptr = ptr.add(128);
          rem -= 128;
          blk = blk.wrapping_add(8);
        }

        while rem >= 64 {
          let x0 = c0;
          let x1 = ctx.add_u64(x0, step1);
          let x2 = ctx.add_u64(x0, step2);
          let x3 = ctx.add_u64(x1, step2);
          c0 = ctx.add_u64(x0, step4);
          ctx.ctr_3r_n::<4, XOR>(&rk_li, [x0, x1, x2, x3], ptr);
          ptr = ptr.add(64);
          rem -= 64;
          blk = blk.wrapping_add(4);
        }

        if rem >= 32 {
          let c1 = ctx.add_u64(c0, step1);
          ctx.ctr_3r_n::<2, XOR>(&rk_li, [c0, c1], ptr);
          ptr = ptr.add(32);
          rem -= 32;
          blk = blk.wrapping_add(2);
        }
      }

      #[cfg(not(any(target_arch = "aarch64", target_arch = "x86_64")))]
      {
        let step1 = ctx.ld(CTR_STEP_LI[1].as_ptr());
        let step2 = ctx.ld(CTR_STEP_LI[2].as_ptr());
        let step3 = ctx.ld(CTR_STEP_LI[3].as_ptr());
        let step4 = ctx.ld(CTR_STEP_LI[4].as_ptr());

        while rem >= 64 {
          let x_li = [
            c0,
            ctx.add_u64(c0, step1),
            ctx.add_u64(c0, step2),
            ctx.add_u64(c0, step3),
          ];
          c0 = ctx.add_u64(c0, step4);
          ctx.ctr_3r_n::<4, XOR>(&rk_li, x_li, ptr);
          ptr = ptr.add(64);
          rem -= 64;
          blk = blk.wrapping_add(4);
        }

        if rem >= 32 {
          let c1 = ctx.add_u64(c0, step1);
          ctx.ctr_3r_n::<2, XOR>(&rk_li, [c0, c1], ptr);
          ptr = ptr.add(32);
          rem -= 32;
          blk = blk.wrapping_add(2);
        }
      }
    }

    ctr_1x128::<L, XOR>(ctx, &rk_li, blk, ptr, rem);
  }
}
