//! Frozen persistent hashes, deterministic mixing and 64-bit bijections.
//!
//! Every value that reaches durable storage must stay byte-identical across
//! dependency upgrades, so this module owns the algorithms instead of forwarding
//! to a third-party crate whose implementation may change. The constants and
//! vectors here are a persisted format: changing one silently invalidates stored
//! Valkey keys, HLL registers and HNSW node levels.
//!
//! [`xxh3_64`] is the scalar XXH3 64-bit variant defined by xxHash 0.8 with the
//! default secret and a zero seed.
//! [`splitmix64`] is the SplitMix64 finalizer with a fixed increment, and
//! [`biject64`] / [`unbiject64`] are its inverse pair over the full `u64` domain.

const PRIME32_1: u32 = 0x9E37_79B1;
const PRIME32_2: u32 = 0x85EB_CA77;
const PRIME32_3: u32 = 0xC2B2_AE3D;
const PRIME64_1: u64 = 0x9E37_79B1_85EB_CA87;
const PRIME64_2: u64 = 0xC2B2_AE3D_27D4_EB4F;
const PRIME64_3: u64 = 0x1656_67B1_9E37_79F9;
const PRIME64_4: u64 = 0x85EB_CA77_C2B2_AE63;
const PRIME64_5: u64 = 0x27D4_EB2F_1656_67C5;

/// Byte width of one XXH3 stripe.
const STRIPE_LEN: usize = 64;
/// Secret bytes consumed by one stripe.
const SECRET_CONSUME_RATE: usize = 8;
/// Number of 64-bit accumulators.
const ACC_NB: usize = STRIPE_LEN / 8;
/// Offset of the first secret word folded into the final accumulator.
const SECRET_MERGEACCS_START: usize = 11;
/// Offset of the last full stripe inside the default secret.
const SECRET_LASTACC_START: usize = 7;
/// Largest input still handled by the mid-size path.
const MID_SIZE_MAX: usize = 240;
/// Smallest usable XXH3 secret.
const SECRET_SIZE_MIN: usize = 136;
/// Default XXH3 secret.
const DEFAULT_SECRET: [u8; 192] = [
  0xb8, 0xfe, 0x6c, 0x39, 0x23, 0xa4, 0x4b, 0xbe, 0x7c, 0x01, 0x81, 0x2c, 0xf7, 0x21, 0xad, 0x1c,
  0xde, 0xd4, 0x6d, 0xe9, 0x83, 0x90, 0x97, 0xdb, 0x72, 0x40, 0xa4, 0xa4, 0xb7, 0xb3, 0x67, 0x1f,
  0xcb, 0x79, 0xe6, 0x4e, 0xcc, 0xc0, 0xe5, 0x78, 0x82, 0x5a, 0xd0, 0x7d, 0xcc, 0xff, 0x72, 0x21,
  0xb8, 0x08, 0x46, 0x74, 0xf7, 0x43, 0x24, 0x8e, 0xe0, 0x35, 0x90, 0xe6, 0x81, 0x3a, 0x26, 0x4c,
  0x3c, 0x28, 0x52, 0xbb, 0x91, 0xc3, 0x00, 0xcb, 0x88, 0xd0, 0x65, 0x8b, 0x1b, 0x53, 0x2e, 0xa3,
  0x71, 0x64, 0x48, 0x97, 0xa2, 0x0d, 0xf9, 0x4e, 0x38, 0x19, 0xef, 0x46, 0xa9, 0xde, 0xac, 0xd8,
  0xa8, 0xfa, 0x76, 0x3f, 0xe3, 0x9c, 0x34, 0x3f, 0xf9, 0xdc, 0xbb, 0xc7, 0xc7, 0x0b, 0x4f, 0x1d,
  0x8a, 0x51, 0xe0, 0x4b, 0xcd, 0xb4, 0x59, 0x31, 0xc8, 0x9f, 0x7e, 0xc9, 0xd9, 0x78, 0x73, 0x64,
  0xea, 0xc5, 0xac, 0x83, 0x34, 0xd3, 0xeb, 0xc3, 0xc5, 0x81, 0xa0, 0xff, 0xfa, 0x13, 0x63, 0xeb,
  0x17, 0x0d, 0xdd, 0x51, 0xb7, 0xf0, 0xda, 0x49, 0xd3, 0x16, 0x55, 0x26, 0x29, 0xd4, 0x68, 0x9e,
  0x2b, 0x16, 0xbe, 0x58, 0x7d, 0x47, 0xa1, 0xfc, 0x8f, 0xf8, 0xb8, 0xd1, 0x7a, 0xd0, 0x31, 0xce,
  0x45, 0xcb, 0x3a, 0x8f, 0x95, 0x16, 0x04, 0x28, 0xaf, 0xd7, 0xfb, 0xca, 0xbb, 0x4b, 0x40, 0x7e,
];

/// Fixed increment of the frozen SplitMix64 mixer.
pub const SPLITMIX_GAMMA: u64 = 0x9E37_79B9_7F4A_7C15;
/// First odd multiplier of the frozen SplitMix64 mixer.
pub const SPLITMIX_MIX1: u64 = 0xBF58_476D_1CE4_E5B9;
/// Second odd multiplier of the frozen SplitMix64 mixer.
pub const SPLITMIX_MIX2: u64 = 0x94D0_49BB_1331_11EB;

/// Computes the frozen XXH3 64-bit hash with the default secret and zero seed.
///
/// The scalar path is byte-identical to the reference implementation on every
/// architecture, which is what makes it safe as a persisted key hash.
pub fn xxh3_64(input: &[u8]) -> u64 {
  match input.len() {
    0..=16 => len_0to16(input),
    17..=128 => len_17to128(input),
    129..=MID_SIZE_MAX => len_129to240(input),
    _ => len_long(input),
  }
}

/// Frozen SplitMix64 mixer.
///
/// Adding an odd constant, xorshifting right and multiplying by an odd constant
/// are all bijections, so this function is a permutation of `u64` as well as a
/// high-quality avalanche mixer.
pub const fn splitmix64(value: u64) -> u64 {
  let mut z = value.wrapping_add(SPLITMIX_GAMMA);
  z = (z ^ (z >> 30)).wrapping_mul(SPLITMIX_MIX1);
  z = (z ^ (z >> 27)).wrapping_mul(SPLITMIX_MIX2);
  z ^ (z >> 31)
}

/// Full-domain 64-bit bijection used to break low-bit skew in persisted keys.
///
/// PD TSO values keep their low 18 bits at zero under low concurrency. Passing
/// such a value through [`splitmix64`] spreads every input bit over the whole
/// output, so a key never collapses into a narrow prefix range.
#[inline]
pub const fn biject64(value: u64) -> u64 {
  splitmix64(value)
}

/// Inverse of [`biject64`].
pub const fn unbiject64(key: u64) -> u64 {
  let mut z = key;
  z ^= z >> 31;
  z ^= z >> 62;
  z = z.wrapping_mul(SPLITMIX_MIX2_INV);
  z ^= z >> 27;
  z ^= z >> 54;
  z = z.wrapping_mul(SPLITMIX_MIX1_INV);
  z ^= z >> 30;
  z ^= z >> 60;
  z.wrapping_sub(SPLITMIX_GAMMA)
}

/// Modular inverse of [`SPLITMIX_MIX2`].
const SPLITMIX_MIX2_INV: u64 = odd_inverse(SPLITMIX_MIX2);
/// Modular inverse of [`SPLITMIX_MIX1`].
const SPLITMIX_MIX1_INV: u64 = odd_inverse(SPLITMIX_MIX1);

/// Newton iteration doubling the number of correct low bits of `a^-1 mod 2^64`.
const fn odd_inverse(a: u64) -> u64 {
  let mut x = a;
  let mut round = 0;
  while round < 6 {
    x = x.wrapping_mul(2_u64.wrapping_sub(a.wrapping_mul(x)));
    round += 1;
  }
  x
}

/// Reads one little-endian `u32`; the caller guarantees `off + 4 <= raw.len()`.
#[inline]
fn read_u32(raw: &[u8], off: usize) -> u32 {
  let mut buf = [0_u8; 4];
  buf.copy_from_slice(&raw[off..off + 4]);
  u32::from_le_bytes(buf)
}

/// Reads one little-endian `u64`; the caller guarantees `off + 8 <= raw.len()`.
#[inline]
fn read_u64(raw: &[u8], off: usize) -> u64 {
  let mut buf = [0_u8; 8];
  buf.copy_from_slice(&raw[off..off + 8]);
  u64::from_le_bytes(buf)
}

/// 64-bit XXH64 avalanche.
#[inline]
const fn avalanche64(mut value: u64) -> u64 {
  value ^= value >> 33;
  value = value.wrapping_mul(PRIME64_2);
  value ^= value >> 29;
  value = value.wrapping_mul(PRIME64_3);
  value ^ (value >> 32)
}

/// 64-bit XXH3 avalanche.
#[inline]
const fn avalanche(mut value: u64) -> u64 {
  value ^= value >> 37;
  value = value.wrapping_mul(0x1656_6791_9E37_79F9);
  value ^ (value >> 32)
}

/// XXH3 strong avalanche used by the 4..=8 byte path.
#[inline]
const fn strong_avalanche(mut value: u64, len: u64) -> u64 {
  value ^= value.rotate_left(49) ^ value.rotate_left(24);
  value = value.wrapping_mul(0x9FB2_1C65_1E98_DF25);
  value ^= (value >> 35).wrapping_add(len);
  value = value.wrapping_mul(0x9FB2_1C65_1E98_DF25);
  value ^ (value >> 28)
}

/// Folds the high and low halves of one 64x64 product.
#[inline]
const fn mul128_fold64(left: u64, right: u64) -> u64 {
  let product = (left as u128) * (right as u128);
  (product as u64) ^ ((product >> 64) as u64)
}

/// Mixes 16 input bytes against 16 secret bytes.
#[inline]
fn mix16(input: &[u8], in_off: usize, secret: &[u8], sec_off: usize) -> u64 {
  let lo = read_u64(input, in_off) ^ read_u64(secret, sec_off);
  let hi = read_u64(input, in_off + 8) ^ read_u64(secret, sec_off + 8);
  mul128_fold64(lo, hi)
}

/// Handles inputs of 0..=16 bytes.
fn len_0to16(input: &[u8]) -> u64 {
  match input.len() {
    0 => avalanche64(read_u64(&DEFAULT_SECRET, 56) ^ read_u64(&DEFAULT_SECRET, 64)),
    1..=3 => {
      let c1 = u32::from(input[0]);
      let c2 = u32::from(input[input.len() >> 1]);
      let c3 = u32::from(input[input.len() - 1]);
      let combo = (c1 << 16) | (c2 << 24) | c3 | ((input.len() as u32) << 8);
      let flip = u64::from(read_u32(&DEFAULT_SECRET, 0) ^ read_u32(&DEFAULT_SECRET, 4));
      avalanche64(u64::from(combo) ^ flip)
    }
    4..=8 => {
      let input1 = read_u32(input, 0);
      let input2 = read_u32(input, input.len() - 4);
      let flip = read_u64(&DEFAULT_SECRET, 8) ^ read_u64(&DEFAULT_SECRET, 16);
      let combined = u64::from(input2) | (u64::from(input1) << 32);
      strong_avalanche(combined ^ flip, input.len() as u64)
    }
    _ => {
      let flip1 = read_u64(&DEFAULT_SECRET, 24) ^ read_u64(&DEFAULT_SECRET, 32);
      let flip2 = read_u64(&DEFAULT_SECRET, 40) ^ read_u64(&DEFAULT_SECRET, 48);
      let input_lo = read_u64(input, 0) ^ flip1;
      let input_hi = read_u64(input, input.len() - 8) ^ flip2;
      let acc = (input.len() as u64)
        .wrapping_add(input_lo.swap_bytes())
        .wrapping_add(input_hi)
        .wrapping_add(mul128_fold64(input_lo, input_hi));
      avalanche(acc)
    }
  }
}

/// Handles inputs of 17..=128 bytes.
fn len_17to128(input: &[u8]) -> u64 {
  let len = input.len();
  let mut acc = (len as u64).wrapping_mul(PRIME64_1);
  if len > 32 {
    if len > 64 {
      if len > 96 {
        acc = acc
          .wrapping_add(mix16(input, 48, &DEFAULT_SECRET, 96))
          .wrapping_add(mix16(input, len - 64, &DEFAULT_SECRET, 112));
      }
      acc = acc
        .wrapping_add(mix16(input, 32, &DEFAULT_SECRET, 64))
        .wrapping_add(mix16(input, len - 48, &DEFAULT_SECRET, 80));
    }
    acc = acc
      .wrapping_add(mix16(input, 16, &DEFAULT_SECRET, 32))
      .wrapping_add(mix16(input, len - 32, &DEFAULT_SECRET, 48));
  }
  acc = acc
    .wrapping_add(mix16(input, 0, &DEFAULT_SECRET, 0))
    .wrapping_add(mix16(input, len - 16, &DEFAULT_SECRET, 16));
  avalanche(acc)
}

/// Handles inputs of 129..=240 bytes.
fn len_129to240(input: &[u8]) -> u64 {
  const START_OFFSET: usize = 3;
  const LAST_OFFSET: usize = 17;

  let len = input.len();
  let rounds = len / 16;
  let mut acc = (len as u64).wrapping_mul(PRIME64_1);
  for idx in 0..8 {
    acc = acc.wrapping_add(mix16(input, 16 * idx, &DEFAULT_SECRET, 16 * idx));
  }
  acc = avalanche(acc);
  for idx in 8..rounds {
    acc = acc.wrapping_add(mix16(
      input,
      16 * idx,
      &DEFAULT_SECRET,
      16 * (idx - 8) + START_OFFSET,
    ));
  }
  acc = acc.wrapping_add(mix16(
    input,
    len - 16,
    &DEFAULT_SECRET,
    SECRET_SIZE_MIN - LAST_OFFSET,
  ));
  avalanche(acc)
}

/// Updates the eight accumulators with one 64-byte stripe.
fn accumulate(acc: &mut [u64; ACC_NB], input: &[u8], in_off: usize, secret: &[u8], sec_off: usize) {
  for idx in 0..ACC_NB {
    let data_val = read_u64(input, in_off + 8 * idx);
    let data_key = data_val ^ read_u64(secret, sec_off + 8 * idx);
    acc[idx ^ 1] = acc[idx ^ 1].wrapping_add(data_val);
    acc[idx] = acc[idx].wrapping_add((data_key & 0xFFFF_FFFF).wrapping_mul(data_key >> 32));
  }
}

/// Scrambles the accumulators between blocks.
fn scramble(acc: &mut [u64; ACC_NB], secret: &[u8], sec_off: usize) {
  for (idx, slot) in acc.iter_mut().enumerate() {
    let mut value = *slot ^ (*slot >> 47);
    value ^= read_u64(secret, sec_off + 8 * idx);
    *slot = value.wrapping_mul(u64::from(PRIME32_1));
  }
}

/// Handles inputs longer than [`MID_SIZE_MAX`].
fn len_long(input: &[u8]) -> u64 {
  let mut acc = [
    u64::from(PRIME32_3),
    PRIME64_1,
    PRIME64_2,
    PRIME64_3,
    PRIME64_4,
    u64::from(PRIME32_2),
    PRIME64_5,
    u64::from(PRIME32_1),
  ];
  let nb_stripes = (DEFAULT_SECRET.len() - STRIPE_LEN) / SECRET_CONSUME_RATE;
  let block_len = STRIPE_LEN * nb_stripes;
  let nb_blocks = (input.len() - 1) / block_len;

  for block in 0..nb_blocks {
    let base = block * block_len;
    for stripe in 0..nb_stripes {
      accumulate(
        &mut acc,
        input,
        base + stripe * STRIPE_LEN,
        &DEFAULT_SECRET,
        stripe * SECRET_CONSUME_RATE,
      );
    }
    scramble(&mut acc, &DEFAULT_SECRET, DEFAULT_SECRET.len() - STRIPE_LEN);
  }

  let base = nb_blocks * block_len;
  let stripes = ((input.len() - 1) - base) / STRIPE_LEN;
  for stripe in 0..stripes {
    accumulate(
      &mut acc,
      input,
      base + stripe * STRIPE_LEN,
      &DEFAULT_SECRET,
      stripe * SECRET_CONSUME_RATE,
    );
  }
  accumulate(
    &mut acc,
    input,
    input.len() - STRIPE_LEN,
    &DEFAULT_SECRET,
    DEFAULT_SECRET.len() - STRIPE_LEN - SECRET_LASTACC_START,
  );

  let mut result = (input.len() as u64).wrapping_mul(PRIME64_1);
  for idx in 0..4 {
    let lo = acc[2 * idx] ^ read_u64(&DEFAULT_SECRET, SECRET_MERGEACCS_START + 16 * idx);
    let hi = acc[2 * idx + 1] ^ read_u64(&DEFAULT_SECRET, SECRET_MERGEACCS_START + 16 * idx + 8);
    result = result.wrapping_add(mul128_fold64(lo, hi));
  }
  avalanche(result)
}
