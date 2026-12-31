use core::array::from_fn;
use std::hash::{BuildHasher, Hash, Hasher};

use aok::{OK, Void};
use fastrand::Rng;
#[cfg(feature = "cpu")]
use fearless_simd::Level;
#[cfg(feature = "cpu")]
use ihash::cpu;
use ihash::{
  HashMap, HashMapExt, HashSet, HashSetExt, IBuildHasher, IHasher, hash32, hash64, hash128,
  hash256, seed as ihash_seed,
};
use log::info;

mod common;

#[cfg(feature = "cpu")]
#[test]
fn hw_matches_cpu_across_sizes_and_offsets() -> Void {
  let mut rng = Rng::with_seed(0xA1B2_C3D4_E5F6_0708);
  let mut buf_li = vec![0u8; 65_600];
  rng.fill(&mut buf_li);

  let seed_li = [
    0u64,
    1,
    u64::MAX,
    42,
    1u64 << 63,
    u64::MAX - 1,
    0x1234_5678_9ABC_DEF0,
  ];
  let level = Level::try_detect().unwrap_or_else(Level::baseline);
  let baseline = Level::baseline();

  let check_slice = |slice: &[u8], seed: u64| {
    let h128 = ihash_seed::hash128(slice, seed);
    let h256 = ihash_seed::hash256(slice, seed);
    assert_eq!(h128.to_le_bytes(), h256[..16]);
    assert_eq!(ihash_seed::hash64(slice, seed), h128 as u64);
    assert_eq!(ihash_seed::hash32(slice, seed), h128 as u32);
    if seed == 0 {
      assert_eq!(hash32(slice), h128 as u32);
      assert_eq!(hash64(slice), h128 as u64);
      assert_eq!(hash128(slice), h128);
      assert_eq!(hash256(slice), h256);
      assert_eq!(cpu::hash64(slice), h128 as u64);
      assert_eq!(cpu::hash256_with_level(slice, baseline), h256);
    }

    assert_eq!(h128, cpu::seed::hash128(slice, seed));
    assert_eq!(h128, cpu::seed::hash128_with_level(slice, seed, level));
    assert_eq!(h128, cpu::seed::hash128_with_level(slice, seed, baseline));
    assert_eq!(h256, cpu::seed::hash256(slice, seed));
    assert_eq!(h256, cpu::seed::hash256_with_level(slice, seed, baseline));
    assert_eq!(cpu::seed::hash64(slice, seed), h128 as u64);
    assert_eq!(
      cpu::seed::hash64_with_level(slice, seed, baseline),
      h128 as u64
    );
    assert_eq!(cpu::seed::hash32(slice, seed), h128 as u32);
    assert_eq!(
      cpu::seed::hash32_with_level(slice, seed, baseline),
      h128 as u32
    );
  };

  for len in 0..=4500usize {
    let off = len % 17;
    let slice = &buf_li[off..off + len];
    let seed = seed_li[len % seed_li.len()];
    check_slice(slice, seed);
  }
  for (idx, &len) in [16_384usize, 65_536].iter().enumerate() {
    let slice = &buf_li[13..13 + len];
    check_slice(slice, seed_li[idx]);
  }

  let mut hw_h = ihash_seed::hasher(0x5555_AAAA);
  let mut cpu_h = cpu::seed::hasher(0x5555_AAAA);
  let mut base_h = cpu::seed::hasher_with_level(0x5555_AAAA, baseline);
  for step in [0usize, 1, 7, 16, 65, 300, 1500, 3000] {
    hw_h.write(&buf_li[..step]);
    cpu_h.write(&buf_li[..step]);
    base_h.write(&buf_li[..step]);
    hw_h.write_u64(step as u64);
    cpu_h.write_u64(step as u64);
    base_h.write_u64(step as u64);
    hw_h.write_u128(step as u128 * 997);
    cpu_h.write_u128(step as u128 * 997);
    base_h.write_u128(step as u128 * 997);
  }
  assert_eq!(hw_h.finish_u128(), cpu_h.finish_u128());
  assert_eq!(hw_h.finish_u128(), base_h.finish_u128());
  assert_eq!(hw_h.finish(), cpu_h.finish());
  assert_eq!(hw_h.finish(), base_h.finish());

  for out_len in [0usize, 1, 16, 32, 47, 64, 96, 128, 300, 1024, 2050] {
    let mut hw_out_li = vec![0u8; out_len];
    let mut cpu_out_li = vec![0u8; out_len];
    let mut base_out_li = vec![0u8; out_len];
    ihash_seed::hash_xof(&buf_li[..200], 99, &mut hw_out_li);
    cpu::seed::hash_xof_with_level(&buf_li[..200], 99, &mut cpu_out_li, level);
    cpu::seed::hash_xof_with_level(&buf_li[..200], 99, &mut base_out_li, baseline);
    assert_eq!(hw_out_li, cpu_out_li);
    assert_eq!(hw_out_li, base_out_li);

    let mut hw_s = ihash::Stream::new(&buf_li[..200]);
    let mut cpu_s = cpu::Stream::with_level(&buf_li[..200], baseline);
    let mut s_hw_li = vec![0xA5u8; out_len];
    let mut s_cpu_li = vec![0xA5u8; out_len];
    hw_s.xor_keystream(&mut s_hw_li);
    cpu_s.xor_keystream(&mut s_cpu_li);
    assert_eq!(s_hw_li, s_cpu_li);
  }

  let hw_map = ihash_seed::hash_map::<&str, u64>(77);
  let mut cpu_map = cpu::seed::hash_map::<&str, u64>(77);
  let mut lvl_map = cpu::seed::hash_map_with_level::<&str, u64>(77, baseline);
  assert_eq!(
    hw_map.hasher().hash_one("alpha"),
    cpu_map.hasher().hash_one("alpha")
  );
  assert_eq!(
    hw_map.hasher().hash_one("alpha"),
    lvl_map.hasher().hash_one("alpha")
  );
  cpu_map.insert("alpha", 1);
  lvl_map.insert("alpha", 1);
  assert_eq!(cpu_map.get("alpha"), Some(&1));
  assert_eq!(lvl_map.get("alpha"), Some(&1));

  let mut cpu_dyn_map: cpu::HashMap<&str, u64> = cpu::HashMap::new();
  cpu_dyn_map.insert("beta", 2);
  let cpu_cap_map: cpu::HashMap<&str, u64> = cpu::HashMap::with_capacity(8);
  assert!(cpu_cap_map.capacity() >= 8);

  let mut cpu_set: cpu::HashSet<u64> = cpu::HashSet::with_capacity(4);
  assert!(cpu_set.insert(9));
  let mut cpu_seeded_set = cpu::seed::hash_set::<u64>(77);
  let mut lvl_seeded_set = cpu::seed::hash_set_with_level::<u64>(77, baseline);
  assert!(cpu_seeded_set.insert(9));
  assert!(lvl_seeded_set.insert(9));
  OK
}

#[test]
fn all_bytes_are_consumed() -> Void {
  for size in 1..=2600usize {
    let mut byte_li = vec![0x2Au8; size];
    let base_128 = hash128(&byte_li);
    let check_256 = matches!(size, 64 | 65 | 129 | 257 | 513 | 1025 | 2049);
    let base_256_li = if check_256 {
      hash256(&byte_li)
    } else {
      [0u8; 32]
    };
    for idx in 0..size {
      let prev = byte_li[idx];
      byte_li[idx] ^= 0x55;
      let mut_128 = hash128(&byte_li);
      assert_ne!(
        base_128, mut_128,
        "byte {idx} ignored in hash128 at len={size}"
      );
      if check_256 {
        let mut_256_li = hash256(&byte_li);
        assert_ne!(
          base_256_li[16..],
          mut_256_li[16..],
          "byte {idx} ignored in hi256 at len={size}"
        );
      }
      byte_li[idx] = prev;
    }
  }
  OK
}

#[test]
fn does_not_read_outside_bounds() -> Void {
  let mut rng = Rng::with_seed(0xDEAD_BEEF_CAFE_BABE);
  let mut page_li = vec![0u8; 8192];
  rng.fill(&mut page_li);

  for len in 0..=2600usize {
    let start = 4096 - len;
    let exp128 = ihash_seed::hash128(&page_li[start..4096], 42);
    let exp256 = ihash_seed::hash256(&page_li[start..4096], 42);
    rng.fill(&mut page_li[..start]);
    rng.fill(&mut page_li[4096..]);
    assert_eq!(
      ihash_seed::hash128(&page_li[start..4096], 42),
      exp128,
      "oob changed hash128 at len={len}"
    );
    assert_eq!(
      ihash_seed::hash256(&page_li[start..4096], 42),
      exp256,
      "oob changed hash256 at len={len}"
    );
  }
  OK
}

fn flip_bit(key_li: &mut [u8], start: usize, bit_rem: usize, hash_li: &mut Vec<u64>) {
  hash_li.push(hash64(key_li));
  if bit_rem == 0 {
    return;
  }
  let total_bit = key_li.len() * 8;
  for bit in start..total_bit {
    key_li[bit >> 3] ^= 1 << (bit & 7);
    flip_bit(key_li, bit + 1, bit_rem - 1, hash_li);
    key_li[bit >> 3] ^= 1 << (bit & 7);
  }
}

fn assert_unique_hash_li(mut hash_li: Vec<u64>, label: &str) {
  let cnt = hash_li.len();
  hash_li.sort_unstable();
  hash_li.dedup();
  assert_eq!(cnt, hash_li.len(), "collision detected in {label}");
}

#[test]
fn sparse_inputs_never_collide() -> Void {
  let mut hash_li = Vec::new();
  for len in 0..=40usize {
    flip_bit(&mut vec![0u8; len], 0, 2, &mut hash_li);
  }
  assert_unique_hash_li(hash_li, "len 0..=40 up to 2 bits");

  let mut hash_li = Vec::new();
  flip_bit(&mut [0u8; 64], 0, 2, &mut hash_li);
  assert_unique_hash_li(hash_li, "len 64 up to 2 bits");

  let mut hash_li = Vec::new();
  flip_bit(&mut [0u8; 20], 0, 3, &mut hash_li);
  assert_unique_hash_li(hash_li, "len 20 up to 3 bits");

  let mut hash_li = Vec::new();
  flip_bit(&mut [0u8; 32], 0, 3, &mut hash_li);
  assert_unique_hash_li(hash_li, "len 32 up to 3 bits");

  let mut hash_li = Vec::new();
  for len in [129usize, 513, 2049] {
    let mut key_li = vec![0u8; len];
    hash_li.push(hash64(&key_li));
    for bit in 0..(len * 8) {
      key_li[bit >> 3] ^= 1 << (bit & 7);
      hash_li.push(hash64(&key_li));
      key_li[bit >> 3] ^= 1 << (bit & 7);
    }
  }
  assert_unique_hash_li(hash_li, "large boundaries 1-bit");

  fn check_diag512(seed: Option<u64>) {
    // Regression guard for 512-bit 3-bit diagonal and Super-Sbox sparse keys in 33..=64B.
    const DIAG512_LI: [[usize; 3]; 12] = [
      [53, 290, 329],
      [58, 294, 368],
      [53, 294, 368],
      [58, 290, 329],
      [307, 463, 503],
      [415, 416, 462],
      [268, 311, 479],
      [305, 475, 486],
      [21, 383, 466],
      [21, 262, 300],
      [94, 306, 393],
      [94, 395, 438],
    ];
    let diag_li: [(u64, u128, [u8; 32]); 12] = from_fn(|i| {
      let mut key_li = [0u8; 64];
      for bit in DIAG512_LI[i] {
        key_li[bit >> 3] |= 1 << (bit & 7);
      }
      match seed {
        Some(s) => (
          ihash_seed::hash64(&key_li, s),
          ihash_seed::hash128(&key_li, s),
          ihash_seed::hash256(&key_li, s),
        ),
        None => (hash64(&key_li), hash128(&key_li), hash256(&key_li)),
      }
    });
    let mut rem = diag_li.as_slice();
    while let Some((head, tail)) = rem.split_first() {
      for other in tail {
        assert_ne!(head.0, other.0);
        assert_ne!(head.1, other.1);
        assert_ne!(head.2, other.2);
      }
      rem = tail;
    }
  }

  check_diag512(None);
  for seed in [0u64, 1, 42, u64::MAX] {
    check_diag512(Some(seed));
  }
  OK
}

#[test]
fn sparse_seed_and_two_byte_pairs_no_collision() -> Void {
  // Guards against linear cancellation between sparse keys and spaced seeds across len 16..=38.
  fn expand_spaced(v: u64, shift: u32) -> u32 {
    let mut out = 0u32;
    for i in 0..7usize {
      out |= (((v >> i) & 1) as u32) << (i * 4);
    }
    out << shift
  }

  let mut hash_li = Vec::with_capacity(20_000);
  let mut msg_li = [0u8; 40];
  for seed_mask in 1..32u64 {
    for shift in 0..4u32 {
      let seed = expand_spaced(seed_mask, shift) as u64;
      for key_mask in 1..32u64 {
        let key = expand_spaced(key_mask, shift);
        msg_li[..4].copy_from_slice(&key.to_le_bytes());
        for len in [16usize, 18, 20, 24, 32, 38] {
          hash_li.push(ihash_seed::hash64(&msg_li[..len], seed));
        }
      }
    }
  }
  assert_unique_hash_li(hash_li, "spaced (key, seed) len 16..=38");
  OK
}

#[test]
fn avalanche_sac_check() -> Void {
  let mut rng = Rng::with_seed(0x5555_AAAA_1111_9999);
  for &len in &[1usize, 7, 15, 16, 17, 64, 65, 128, 129, 257, 513, 2049] {
    let mut msg_li = vec![0u8; len];
    let mut flip_128 = 0u64;
    let mut flip_hi = 0u64;
    let trial_cnt = 400u64;
    let total_bit = len * 8;
    for t in 0..trial_cnt {
      rng.fill(&mut msg_li);
      let base_li = ihash_seed::hash256(&msg_li, t);
      let bit = (t as usize * 37) % total_bit;
      msg_li[bit >> 3] ^= 1 << (bit & 7);
      let next_li = ihash_seed::hash256(&msg_li, t);
      flip_128 += base_li[..16]
        .iter()
        .zip(&next_li[..16])
        .map(|(a, b)| (a ^ b).count_ones() as u64)
        .sum::<u64>();
      flip_hi += base_li[16..]
        .iter()
        .zip(&next_li[16..])
        .map(|(a, b)| (a ^ b).count_ones() as u64)
        .sum::<u64>();
    }
    let ratio_128 = flip_128 as f64 / (trial_cnt as f64 * 128.0);
    let ratio_hi = flip_hi as f64 / (trial_cnt as f64 * 128.0);
    assert!(
      (0.47..=0.53).contains(&ratio_128),
      "128-bit avalanche {ratio_128:.4} at len={len}"
    );
    assert!(
      (0.47..=0.53).contains(&ratio_hi),
      "hi-128 avalanche {ratio_hi:.4} at len={len}"
    );
  }
  OK
}

#[test]
fn hash_map_and_set_scenarios() -> Void {
  let mut map: HashMap<&str, i32> = HashMap::new();
  assert!(map.insert("alpha", 1).is_none());
  assert!(map.insert("beta", 2).is_none());
  assert_eq!(map.get("alpha"), Some(&1));

  let mut map_cap = HashMap::<String, usize>::with_capacity(16);
  for i in 0..32usize {
    let k = format!("key-{i:04}-payload");
    assert!(map_cap.insert(k, i).is_none());
  }
  assert_eq!(map_cap.len(), 32);

  let mut seeded_map = ihash_seed::hash_map::<&str, u32>(99);
  seeded_map.insert("k", 7);
  assert_eq!(seeded_map.get("k"), Some(&7));

  let mut set: HashSet<u64> = HashSet::new();
  assert!(set.insert(42));
  assert!(!set.insert(42));

  let mut seeded_set = ihash_seed::hash_set::<u64>(99);
  assert!(seeded_set.insert(7));

  let set_cap = HashSet::<u128>::with_capacity(8);
  assert!(set_cap.capacity() >= 8);

  let bh = IBuildHasher::new();
  assert_ne!(bh.hash_one((1u64, 2u64)), bh.hash_one((2u64, 1u64)));

  let mut h1 = ihash_seed::hasher(77);
  h1.write_u64(1);
  h1.write_u64(2);
  let mut h2 = ihash_seed::hasher(77);
  h2.write_u64(2);
  h2.write_u64(1);
  assert_ne!(h1.finish(), h2.finish());

  let mut h3 = bh.build_hasher();
  (123u32, "hello").hash(&mut h3);
  h3.write(&[1u8, 2, 3]);
  let mut h4 = bh.build_hasher();
  h4.write_u32(123);
  "hello".hash(&mut h4);
  h4.write(&[1u8, 2, 3]);
  assert_eq!(h3.finish(), h4.finish());

  let bh_a = IBuildHasher::default();
  let bh_b = IBuildHasher::default();
  assert_ne!(bh_a.hash_one(42u64), bh_b.hash_one(42u64));
  OK
}

#[test]
fn verify_cross_platform_vectors() -> Void {
  let data_li: Vec<u8> = (0..8192usize).map(|i| (i * 31 + 7) as u8).collect();
  let seed_li = [0u64, 42, u64::MAX, 1u64 << 63];
  let len_li = [
    0usize, 1, 2, 3, 4, 7, 8, 15, 16, 17, 31, 32, 33, 48, 49, 64, 65, 96, 97, 128, 129, 256, 512,
    513, 1024, 2048, 2049, 4242, 8192,
  ];
  let mut digest_acc = 0u128;
  let mut digest_hi = 0u128;
  for &len in &len_li {
    for &seed in &seed_li {
      let hw_val = ihash_seed::hash128(&data_li[..len], seed);
      let hw_256 = ihash_seed::hash256(&data_li[..len], seed);
      assert_eq!(hw_val.to_le_bytes(), hw_256[..16]);
      #[cfg(feature = "cpu")]
      {
        assert_eq!(hw_val, cpu::seed::hash128(&data_li[..len], seed));
        assert_eq!(hw_256, cpu::seed::hash256(&data_li[..len], seed));
      }
      digest_acc = digest_acc.rotate_left(7) ^ hw_val;
      let hi = u128::from_le_bytes(hw_256.as_chunks::<16>().0[1]);
      digest_hi = digest_hi.rotate_left(11) ^ hi;
    }
  }

  let mut hasher = ihash_seed::hasher(1234);
  hasher.write_u8(1);
  hasher.write_u16(2);
  hasher.write_u32(3);
  hasher.write_u64(4);
  hasher.write_u128(5);
  hasher.write_i32(-77);
  hasher.write(&data_li[..5]);
  hasher.write(&data_li[..15]);
  hasher.write(&data_li[..16]);
  hasher.write(&data_li[..40]);
  hasher.write(&data_li[..300]);
  hasher.write(&data_li[..1200]);
  let hasher_128 = hasher.finish_u128();
  let hasher_64 = hasher.finish();
  assert_eq!(hasher_64, hasher_128 as u64);

  let mut hasher_default = IHasher::default();
  hasher_default.write(b"Hello World");
  let hello_hash = hasher_default.finish_u128();
  let hello_world_0 = hash128(b"Hello World");

  info!("cross_platform_acc=0x{digest_acc:032x}");
  info!("cross_platform_hi=0x{digest_hi:032x}");
  info!("hasher_128=0x{hasher_128:032x}");
  info!("hello_hasher=0x{hello_hash:032x}");
  info!("hello_world_0=0x{hello_world_0:032x}");
  assert_eq!(digest_acc, 0x0b9b4c3b_35fed211_9c76aa42_4c5027fa);
  assert_eq!(digest_hi, 0x39accd72_0d43f889_57ac8311_72d404df);
  assert_eq!(hasher_128, 0x0b930c7d_e727c72b_b784d2ae_6f23c992);
  assert_eq!(hello_hash, 0xfb40a591_19f26858_539df307_01c33998);
  assert_eq!(hello_world_0, 0x06137ea9_1d859211_251c7ca8_bccbc91d);
  assert_eq!(hash32(b"Hello World"), hello_world_0 as u32);
  OK
}
