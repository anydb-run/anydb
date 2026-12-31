use blake2::{Blake2b512, Digest};
use drs_kdf::{HASH_LEN, PwHash, SALT_LEN, TAG_LEN, VER_V1, VER_V1_IMHF, VER_V2};

const DOMAIN_TAG: &[u8] = b"drs_kdf/v1/hybrid-drs-brg";
const DIGEST_LEN: usize = 64;
const HALF_DIGEST_LEN: usize = 32;
const BLOCK_WORD: usize = 128;
const BLOCK_BYTE: usize = BLOCK_WORD * 8;
const LO_MASK: u64 = 0xFFFF_FFFF;
const MATRIX_DIM: usize = 8;
const ROW_WORD: usize = 16;
const SEED_BASE: u64 = 0x243F_6A88_85A3_08D3;
const MIX_PASS: u64 = 0x9E37_79B9_7F4A_7C15;
const MIX_IDX: u64 = 0xBF58_476D_1CE4_E5B9;

type Block = [u64; BLOCK_WORD];

const fn splitmix64(mut x: u64) -> u64 {
  x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
  x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
  x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
  x ^ (x >> 31)
}

const fn bit_rev(val: usize, width: u32) -> usize {
  val.reverse_bits() >> (usize::BITS - width)
}

const fn ref_idx_imhf(pass: u32, idx: usize, n_block: usize) -> usize {
  let half = n_block / 2;
  if idx < half {
    let max_dist = if pass == 0 { idx } else { n_block - 1 };
    let r0 = splitmix64(
      SEED_BASE ^ (pass as u64).wrapping_mul(MIX_PASS) ^ (idx as u64).wrapping_mul(MIX_IDX),
    );
    let r1 = splitmix64(r0);
    let max_exp = usize::BITS - 1 - max_dist.leading_zeros();
    let exp = (r0 % (max_exp as u64 + 1)) as u32;
    let base = 1usize << exp;
    let rem = max_dist - base + 1;
    let span = if rem < base { rem } else { base };
    let dist = base + ((r1 as usize) % span);
    if pass == 0 {
      idx - dist
    } else {
      (idx + n_block - dist) % n_block
    }
  } else {
    let half_bit = half.trailing_zeros();
    let k = idx - half;
    let pass_mask =
      (splitmix64(SEED_BASE ^ (pass as u64).wrapping_mul(MIX_PASS)) as usize) & (half - 1);
    let mixed = if pass == 0 { k } else { k ^ pass_mask };
    bit_rev(mixed, half_bit)
  }
}

fn ref_idx(pass: u32, idx: usize, n_block: usize, prev_word: u64, data_dependent: bool) -> usize {
  if pass > 0 && data_dependent {
    (prev_word as usize) % n_block
  } else {
    ref_idx_imhf(pass, idx, n_block)
  }
}

const fn f_blamka(a: u64, b: u64) -> u64 {
  let lo = (a & LO_MASK).wrapping_mul(b & LO_MASK);
  a.wrapping_add(b).wrapping_add(lo << 1)
}

const fn g(a: u64, b: u64, c: u64, d: u64) -> (u64, u64, u64, u64) {
  let a = f_blamka(a, b);
  let d = (d ^ a).rotate_right(32);
  let c = f_blamka(c, d);
  let b = (b ^ c).rotate_right(24);
  let a = f_blamka(a, b);
  let d = (d ^ a).rotate_right(16);
  let c = f_blamka(c, d);
  let b = (b ^ c).rotate_right(63);
  (a, b, c, d)
}

fn p_round(v: &mut [u64; ROW_WORD]) {
  for col in 0..4 {
    let (a, b, c, d) = g(v[col], v[col + 4], v[col + 8], v[col + 12]);
    v[col] = a;
    v[col + 4] = b;
    v[col + 8] = c;
    v[col + 12] = d;
  }
  let (a0, b1, c2, d3) = g(v[0], v[5], v[10], v[15]);
  v[0] = a0;
  v[5] = b1;
  v[10] = c2;
  v[15] = d3;

  let (a1, b2, c3, d0) = g(v[1], v[6], v[11], v[12]);
  v[1] = a1;
  v[6] = b2;
  v[11] = c3;
  v[12] = d0;

  let (a2, b3, c0, d1) = g(v[2], v[7], v[8], v[13]);
  v[2] = a2;
  v[7] = b3;
  v[8] = c0;
  v[13] = d1;

  let (a3, b0, c1, d2) = g(v[3], v[4], v[9], v[14]);
  v[3] = a3;
  v[4] = b0;
  v[9] = c1;
  v[14] = d2;
}

fn fill_block(prev: &Block, ref_block: &Block, out: &mut Block, xor_old: bool) {
  let mut r = [0u64; BLOCK_WORD];
  for ((dst, &p), &q) in r.iter_mut().zip(prev.iter()).zip(ref_block.iter()) {
    *dst = p ^ q;
  }
  let mut z = r;

  let (z_row_li, _) = z.as_chunks_mut::<ROW_WORD>();
  for row in z_row_li.iter_mut() {
    p_round(row);
  }

  let mut col_buf = [0u64; ROW_WORD];
  for col in 0..MATRIX_DIM {
    let off = col * 2;
    for row in 0..MATRIX_DIM {
      let base = row * ROW_WORD + off;
      col_buf[row * 2] = z[base];
      col_buf[row * 2 + 1] = z[base + 1];
    }
    p_round(&mut col_buf);
    for row in 0..MATRIX_DIM {
      let base = row * ROW_WORD + off;
      z[base] = col_buf[row * 2];
      z[base + 1] = col_buf[row * 2 + 1];
    }
  }

  if xor_old {
    for ((dst, &rv), &zv) in out.iter_mut().zip(r.iter()).zip(z.iter()) {
      *dst ^= rv ^ zv;
    }
  } else {
    for ((dst, &rv), &zv) in out.iter_mut().zip(r.iter()).zip(z.iter()) {
      *dst = rv ^ zv;
    }
  }
}

fn h_prime(seed: &[u8], out: &mut [u8]) {
  let out_len_le = (out.len() as u32).to_le_bytes();
  let mut hasher = Blake2b512::new();
  hasher.update(out_len_le);
  hasher.update(seed);
  let mut v = hasher.finalize();

  if out.len() <= DIGEST_LEN {
    out.copy_from_slice(&v[..out.len()]);
    return;
  }

  let mut offset = 0usize;
  out[offset..offset + HALF_DIGEST_LEN].copy_from_slice(&v[..HALF_DIGEST_LEN]);
  offset += HALF_DIGEST_LEN;

  while out.len() - offset > DIGEST_LEN {
    let mut step = Blake2b512::new();
    step.update(v);
    v = step.finalize();
    out[offset..offset + HALF_DIGEST_LEN].copy_from_slice(&v[..HALF_DIGEST_LEN]);
    offset += HALF_DIGEST_LEN;
  }

  let mut last = Blake2b512::new();
  last.update(v);
  v = last.finalize();
  let rem = out.len() - offset;
  out[offset..].copy_from_slice(&v[..rem]);
}

/// Independent pure-scalar reference implementation for SIMD parity tests.
pub(super) fn hash_scalar_ref(password: &[u8], ver: u8, salt: [u8; SALT_LEN]) -> PwHash {
  let (n_block, pass_n, data_dependent) = match ver {
    VER_V1 => (4096usize, 3u32, true),
    VER_V2 => (16384usize, 3u32, true),
    VER_V1_IMHF => (4096usize, 3u32, false),
    _ => panic!("unexpected test version {ver}"),
  };
  let mode = u8::from(data_dependent);
  let mut hasher = Blake2b512::new();
  hasher.update((DOMAIN_TAG.len() as u32).to_le_bytes());
  hasher.update(DOMAIN_TAG);
  hasher.update([ver]);
  hasher.update((n_block as u32).to_le_bytes());
  hasher.update(pass_n.to_le_bytes());
  hasher.update([mode]);
  hasher.update((salt.len() as u32).to_le_bytes());
  hasher.update(salt);
  hasher.update((password.len() as u32).to_le_bytes());
  hasher.update(password);
  let h0 = hasher.finalize();

  let mut buf = vec![[0u64; BLOCK_WORD]; n_block];
  // Split the first two blocks so each seed target owns a distinct borrow.
  let (head, tail) = buf.split_at_mut(1);
  for (idx, dst) in [(0u32, &mut head[0]), (1u32, &mut tail[0])] {
    let mut seed = [0u8; DIGEST_LEN + 4];
    seed[..DIGEST_LEN].copy_from_slice(&h0);
    seed[DIGEST_LEN..].copy_from_slice(&idx.to_le_bytes());
    let mut raw = [0u8; BLOCK_BYTE];
    h_prime(&seed, &mut raw);
    for (word, chunk) in dst.iter_mut().zip(raw.as_chunks::<8>().0.iter()) {
      *word = u64::from_le_bytes(*chunk);
    }
  }

  for pass in 0..pass_n {
    let start = if pass == 0 { 2 } else { 0 };
    let xor_old = pass > 0;
    for idx in start..n_block {
      let prev_idx = if idx == 0 { n_block - 1 } else { idx - 1 };
      let prev_word = buf[prev_idx][0];
      let j = ref_idx(pass, idx, n_block, prev_word, data_dependent);
      let prev_buf = buf[prev_idx];
      let ref_buf = buf[j];
      fill_block(&prev_buf, &ref_buf, &mut buf[idx], xor_old);
    }
  }

  let mut last_raw = [0u8; BLOCK_BYTE];
  for (chunk, &word) in last_raw
    .as_chunks_mut::<8>()
    .0
    .iter_mut()
    .zip(buf[n_block - 1].iter())
  {
    *chunk = word.to_le_bytes();
  }
  let mut tag = [0u8; TAG_LEN];
  h_prime(&last_raw, &mut tag);

  let mut out = [0u8; HASH_LEN];
  out[0] = ver;
  out[1..1 + SALT_LEN].copy_from_slice(&salt);
  out[1 + SALT_LEN..HASH_LEN].copy_from_slice(&tag);
  out
}
