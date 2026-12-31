use std::{
  hash::{BuildHasher, Hasher},
  thread,
};

use aok::{OK, Void};
use fastrand::Rng;
use ihash::{
  HashMap, HashMapExt, HashSet, HashSetExt, IBuildHasher,
  seed::{hash64, hash128, hash256, hasher as seeded_hasher},
};
use log::info;

mod common;

const AES_SBOX_LI: [u8; 256] = {
  let mut sbox_li = [0x63; 256];
  let (mut p, mut q) = (1u8, 1u8);
  loop {
    p ^= mul2(p);
    q ^= q << 1;
    q ^= q << 2;
    q ^= q << 4;
    if q & 0x80 != 0 {
      q ^= 0x09;
    }
    sbox_li[p as usize] =
      0x63 ^ q ^ q.rotate_left(1) ^ q.rotate_left(2) ^ q.rotate_left(3) ^ q.rotate_left(4);
    if p == 1 {
      break sbox_li;
    }
  }
};

const fn mul2(x: u8) -> u8 {
  (x << 1) ^ if x & 0x80 != 0 { 0x1B } else { 0 }
}

fn mc_first_byte_col(d: u8) -> [u8; 4] {
  [mul2(d), d, d, mul2(d) ^ d]
}

fn aes_zero_key_round(block: [u8; 16]) -> [u8; 16] {
  let mut sr_li = [0u8; 16];
  for (i, slot) in sr_li.iter_mut().enumerate() {
    *slot = AES_SBOX_LI[block[(5 * i) % 16] as usize];
  }
  let mut out_li = [0u8; 16];
  for (c, slot) in out_li.as_chunks_mut::<4>().0.iter_mut().enumerate() {
    let a = sr_li[4 * c];
    let b = sr_li[4 * c + 1];
    let c2 = sr_li[4 * c + 2];
    let d = sr_li[4 * c + 3];
    slot[0] = mul2(a) ^ mul2(b) ^ b ^ c2 ^ d;
    slot[1] = a ^ mul2(b) ^ mul2(c2) ^ c2 ^ d;
    slot[2] = a ^ b ^ mul2(c2) ^ mul2(d) ^ d;
    slot[3] = mul2(a) ^ a ^ b ^ c2 ^ mul2(d);
  }
  out_li
}

fn decode_hex(hex_str: &str) -> Vec<u8> {
  let raw = hex_str.as_bytes();
  let mut out_li = Vec::with_capacity(raw.len() / 2);
  for pair in raw.as_chunks::<2>().0 {
    let hi = (pair[0] as char).to_digit(16).expect("hex hi") as u8;
    let lo = (pair[1] as char).to_digit(16).expect("hex lo") as u8;
    out_li.push((hi << 4) | lo);
  }
  out_li
}

const DIFF_COL_LI: [u8; 4] = [0x3E, 0x1F, 0x1F, 0x21];

fn xor_col(dst: &mut [u8], col: [u8; 4]) {
  for (d, c) in dst.iter_mut().zip(col) {
    *d ^= c;
  }
}

/// Verifies 132-byte differential witness and random 1+4-byte differential pairs across 1M seeds.
#[test]
fn same_length_differential_no_collision() -> Void {
  let m_hex = "6516924899c7bb5dcf1b31652bb5a4b5548ca9402f839987186f4a450abff09ef95364178a1ca00cdef991195ba0cac2ea573892083228b270d2e99843dd3400ab5140ffab683a64bf40576be3b8300bf9b92f8ddd371aeaca25b8e9ecd8894432c6afff15f01b87c4e2cd8ee298d0c3bd760f24f4c88a8db65580612a6932895dd6a2df";
  let m_li = decode_hex(m_hex);
  assert_eq!(m_li.len(), 132);
  let mut m_prime_li = m_li.clone();
  m_prime_li[0] ^= 0x01;
  xor_col(&mut m_prime_li[64..68], DIFF_COL_LI);

  let witness_seed = 0x9975_7B9F_F2DD_F94E;
  assert_ne!(
    hash64(&m_li, witness_seed),
    hash64(&m_prime_li, witness_seed)
  );
  assert_ne!(
    hash128(&m_li, witness_seed),
    hash128(&m_prime_li, witness_seed)
  );
  assert_ne!(
    hash256(&m_li, witness_seed),
    hash256(&m_prime_li, witness_seed)
  );

  let mut rng = Rng::with_seed(0x1310_0001);
  let mut col_cnt = 0u64;
  for _ in 0..1_000_000 {
    let s = rng.u64(..);
    if hash64(&m_li, s) == hash64(&m_prime_li, s) {
      col_cnt += 1;
    }
  }
  assert_eq!(
    col_cnt, 0,
    "132B differential witness collided {col_cnt} times"
  );

  for &(len, stride) in &[
    (64usize, 32usize),
    (96usize, 32usize),
    (520usize, 128usize),
    (2052usize, 128usize),
    (2052usize, 256usize),
  ] {
    let mut a_li = vec![0u8; len];
    rng.fill(&mut a_li);
    let mut b_li = a_li.clone();
    b_li[0] ^= 0x01;
    xor_col(&mut b_li[stride..stride + 4], DIFF_COL_LI);

    let mut hit_cnt = 0u64;
    for _ in 0..200_000 {
      let s = rng.u64(..);
      if hash64(&a_li, s) == hash64(&b_li, s) {
        hit_cnt += 1;
      }
    }
    assert_eq!(
      hit_cnt, 0,
      "len={len} stride={stride} collided {hit_cnt} times"
    );
  }
  info!("same-length 1+4 byte differential tests passed with 0 collisions");
  OK
}

/// Verifies 256-way single-lane multicollision and 4^n coset flooding families fail completely.
#[test]
fn multicollision_and_coset_flooding_defeated() -> Void {
  let mut rng = Rng::with_seed(0x1310_0002);
  let mut base_li = vec![0u8; 132];
  rng.fill(&mut base_li);

  let x1 = 0x3Bu8;
  let mut msg_li = Vec::with_capacity(256);
  for v in 0..=255u8 {
    let mut m_li = base_li.clone();
    let d_in = m_li[0] ^ v;
    let d_out = AES_SBOX_LI[(x1 ^ d_in) as usize] ^ AES_SBOX_LI[x1 as usize];
    let col = mc_first_byte_col(d_out);
    m_li[0] = v;
    xor_col(&mut m_li[64..68], col);
    msg_li.push(m_li);
  }

  let mut seen = HashSet::with_capacity(256);
  for _ in 0..2_000 {
    let s = rng.u64(..);
    seen.clear();
    for m in &msg_li {
      assert!(seen.insert(hash64(m, s)), "256-way family collided");
    }
  }

  let coset_li: [(u8, [u8; 4]); 4] = [
    (0x00, [0x00, 0x00, 0x00, 0x00]),
    (0x01, DIFF_COL_LI),
    (0xBC, [0x0C, 0x06, 0x06, 0x0A]),
    (0xBD, [0x32, 0x19, 0x19, 0x2B]),
  ];
  let mut coset_msg_li = Vec::with_capacity(256);
  let base_2052_li = vec![0x42u8; 2052];
  for idx in 0..256usize {
    let mut m_li = base_2052_li.clone();
    for lane in 0..4usize {
      let choice = (idx >> (2 * lane)) & 3;
      let (d_in, col) = coset_li[choice];
      m_li[lane * 16] ^= d_in;
      let next_off = 256 + lane * 16;
      xor_col(&mut m_li[next_off..next_off + 4], col);
    }
    coset_msg_li.push(m_li);
  }

  let coset_seed = 0x8D9B_D6CA_69C6_B7F2;
  seen.clear();
  for m in &coset_msg_li {
    assert!(
      seen.insert(hash64(m, coset_seed)),
      "coset family collided at fixed seed"
    );
  }

  for _ in 0..500 {
    let s = rng.u64(..);
    seen.clear();
    for m in &coset_msg_li {
      assert!(
        seen.insert(hash64(m, s)),
        "coset family collided at random seed"
      );
    }
  }
  info!("256-way and 4^n coset flooding tests passed");
  OK
}

/// Verifies cross-length witnesses (17B vs 18B, 256B vs 247B, 15B vs 16B, 31B vs 32B).
#[test]
fn cross_length_witnesses_no_collision() -> Void {
  let a17_li = decode_hex("002c0000000000c1c1c1c1c10b0b0b0b00");
  let b18_li = decode_hex("002c0000000000c1c1c1c1c10b0b0b0b0b8a");
  assert_eq!(a17_li.len(), 17);
  assert_eq!(b18_li.len(), 18);

  let witness_seed = 0xE728_2C9C_BAFA_E5A1;
  assert_ne!(hash64(&a17_li, witness_seed), hash64(&b18_li, witness_seed));

  let mut rng = Rng::with_seed(0x1310_0003);
  for _ in 0..1_000_000 {
    let s = rng.u64(..);
    assert_ne!(
      hash64(&a17_li, s),
      hash64(&b18_li, s),
      "17B vs 18B collided"
    );
  }

  // Guards 64B <=3-bit column-2 witness pairs from 1/2-round head-tail XOR cancellations.
  let mut s64_a_li = [0u8; 64];
  let mut s64_b_li = [0u8; 64];
  s64_a_li[7] = 0x82;
  s64_a_li[42] = 0x10;
  s64_b_li[8] = 0x01;
  s64_b_li[40] = 0x04;
  s64_b_li[41] = 0x40;
  for s in [0u64, 1, 42, u64::MAX, witness_seed] {
    assert_ne!(
      hash64(&s64_a_li, s),
      hash64(&s64_b_li, s),
      "64B sparse col-2 witness collided"
    );
  }
  for _ in 0..200_000 {
    let s = rng.u64(..);
    assert_ne!(
      hash64(&s64_a_li, s),
      hash64(&s64_b_li, s),
      "64B sparse col-2 witness collided on random seed"
    );
  }

  let mut x256_li = vec![0u8; 256];
  rng.fill(&mut x256_li);
  let mut y247_li = x256_li[..247].to_vec();
  y247_li[246] ^= 0x09;
  for _ in 0..500_000 {
    let s = rng.u64(..);
    assert_ne!(
      hash64(&x256_li, s),
      hash64(&y247_li, s),
      "256B vs 247B collided"
    );
  }

  for s in [0u64, 42, 1, u64::MAX, 0x8000_0000_0000_0000] {
    let mut a16_li = [0u8; 16];
    a16_li[15] = 0xFF;
    assert_ne!(hash64(&a16_li, s), hash64(&[1u8; 15], s));

    let d15_li: Vec<u8> = (0..15).collect();
    let mut d16_li = d15_li.clone();
    d16_li.push(15);
    assert_ne!(hash64(&d15_li, s), hash64(&d16_li, s));

    let d31_li: Vec<u8> = (0..31u8)
      .map(|i| i.wrapping_mul(37).wrapping_add(11))
      .collect();
    let mut d32_li: Vec<u8> = d31_li[..15].iter().map(|x| x.wrapping_add(15)).collect();
    d32_li.push(15);
    d32_li.extend_from_slice(&d31_li[15..]);
    assert_ne!(hash64(&d31_li, s), hash64(&d32_li, s));
  }
  OK
}

/// Verifies IHasher::with_seed has no seed-independent 8-byte translation symmetry.
#[test]
fn hasher_with_seed_asymmetry() -> Void {
  let mut rng = Rng::with_seed(0x1310_0004);
  let mut a_li = vec![0u8; 192];
  rng.fill(&mut a_li);
  let mut b_li = a_li.clone();
  b_li[0] ^= 0x01;
  b_li[8] ^= 0x01;
  xor_col(&mut b_li[64..68], DIFF_COL_LI);
  xor_col(&mut b_li[72..76], DIFF_COL_LI);

  for _ in 0..200_000 {
    let s = rng.u64(..);
    let mut h1 = seeded_hasher(s);
    h1.write(&a_li);
    let mut h2 = seeded_hasher(s);
    h2.write(&b_li);
    assert_ne!(h1.finish(), h2.finish());
  }
  OK
}

/// Verifies IBuildHasher::default produces independent states across threads and maps.
#[test]
fn build_hasher_consecutive_maps_independent() -> Void {
  let mut rng = Rng::with_seed(0x1310_0005);
  let mut key_li = Vec::with_capacity(64);
  for i in 0..64usize {
    let s = format!("{i:04}-{}", "A".repeat(187));
    key_li.push(s);
  }

  let handle_li: Vec<_> = (0..8)
    .map(|_| {
      let sub_key_li = key_li.clone();
      thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(move || {
          let mut prev_li = Vec::with_capacity(128);
          for _ in 0..128 {
            let bh = IBuildHasher::default();
            let mut out_li = Vec::with_capacity(sub_key_li.len());
            for k in &sub_key_li {
              out_li.push(bh.hash_one(k));
            }
            prev_li.push(out_li[0]);
          }
          prev_li.sort_unstable();
          prev_li.dedup();
          assert_eq!(
            prev_li.len(),
            128,
            "consecutive maps in thread repeated hash"
          );
        })
        .expect("spawn thread")
    })
    .collect();

  for h in handle_li {
    h.join().expect("thread join");
  }

  let mut map = HashMap::<String, usize>::new();
  for i in 0..256usize {
    let mut buf_li = vec![b'A'; 192];
    buf_li[0] = b'A' + (i as u8 & 1);
    buf_li[64] = b'A' + ((i >> 1) as u8 & 0x1F);
    buf_li[65] = b'A' + ((i >> 6) as u8 & 3);
    let s = String::from_utf8(buf_li).expect("ascii");
    map.insert(s, i);
  }
  assert_eq!(map.len(), 256);

  let mut s0_li = [0u8; 192];
  let mut s1_li = [0u8; 192];
  s0_li[64] = 100;
  s1_li[64] = 42;
  let b0_li: [u8; 16] = s0_li[64..80].try_into().expect("slice16");
  let b1_li: [u8; 16] = s1_li[64..80].try_into().expect("slice16");
  s0_li[96..112].copy_from_slice(&aes_zero_key_round(b0_li));
  s1_li[96..112].copy_from_slice(&aes_zero_key_round(b1_li));
  assert_ne!(s0_li, s1_li);

  for _ in 0..10_000 {
    let s = rng.u64(..);
    assert_ne!(
      hash128(&s0_li, s),
      hash128(&s1_li, s),
      "sparse 2-block AES witness collided"
    );
  }
  OK
}
