use std::io::Read;

use aok::{OK, Void};
use fastrand::Rng;
#[cfg(feature = "cpu")]
use fearless_simd::Level;
#[cfg(feature = "cpu")]
use ihash::cpu;
use ihash::{Stream, hash_xof, hash32, hash64, hash128, hash256, seed as ihash_seed};
use log::info;

mod common;

#[test]
fn prefix_and_xof_consistency() -> Void {
  let mut rng = Rng::with_seed(0x5A5A_0001);
  let mut data_li = vec![0u8; 2200];
  rng.fill(&mut data_li);

  let len_li = [0usize, 1, 16, 64, 65, 256, 257, 1024, 1025, 2048];
  let out_len_li = [
    0usize, 1, 15, 16, 31, 32, 33, 47, 48, 64, 128, 256, 513, 2048,
  ];

  for &len in &len_li {
    let slice = &data_li[..len];
    assert_eq!(hash32(slice), ihash_seed::hash32(slice, 0));
    assert_eq!(hash64(slice), ihash_seed::hash64(slice, 0));
    assert_eq!(hash128(slice), ihash_seed::hash128(slice, 0));
    assert_eq!(hash256(slice), ihash_seed::hash256(slice, 0));
    let mut xof0_li = [0u8; 64];
    hash_xof(slice, &mut xof0_li);
    assert_eq!(&xof0_li[..32], &hash256(slice));

    let seed = rng.u64(..);
    let h32 = ihash_seed::hash32(slice, seed);
    let h64 = ihash_seed::hash64(slice, seed);
    let h128 = ihash_seed::hash128(slice, seed);
    let h256 = ihash_seed::hash256(slice, seed);

    assert_eq!(h32, h64 as u32);
    assert_eq!(h64, h128 as u64);
    assert_eq!(h128.to_le_bytes(), h256[..16]);

    let mut xof_full_li = vec![0u8; 2048];
    ihash_seed::hash_xof(slice, seed, &mut xof_full_li);
    assert_eq!(&xof_full_li[..32], &h256);

    for &out_len in &out_len_li {
      let mut partial_li = vec![0u8; out_len];
      ihash_seed::hash_xof(slice, seed, &mut partial_li);
      assert_eq!(&partial_li, &xof_full_li[..out_len]);
    }
  }
  info!("Prefix and XOF consistency verified across all lengths");
  OK
}

#[test]
fn stream_seek_chunks_and_xor_roundtrip() -> Void {
  let mut rng = Rng::with_seed(0x5A5A_0002);
  let mut key_li = vec![0u8; 150];
  rng.fill(&mut key_li);
  let seed = 0xCAFE_BABE_1234_5678;

  let total = 2600usize;
  let mut expected_li = vec![0u8; total];
  ihash_seed::hash_xof(&key_li, seed, &mut expected_li);

  let mut s = ihash_seed::stream(&key_li, seed);
  assert_eq!(s.root(), &ihash_seed::hash256(&key_li, seed));
  let chunk_li = [1usize, 7, 15, 16, 17, 63, 64, 127, 128, 255, 257, 1559];
  let mut chunked_li = Vec::with_capacity(total);
  for &sz in &chunk_li {
    let mut part_li = vec![0u8; sz];
    s.fill(&mut part_li);
    chunked_li.extend_from_slice(&part_li);
  }
  assert_eq!(chunked_li, expected_li[..chunked_li.len()]);
  assert_eq!(s.position(), chunked_li.len() as u64);

  let off_li = [0usize, 1, 15, 16, 31, 32, 33, 47, 48, 128, 513, 1999];
  for &off in &off_li {
    let mut buf_li = vec![0u8; 180];
    s.seek(off as u64).fill(&mut buf_li);
    assert_eq!(buf_li, expected_li[off..off + buf_li.len()]);
    assert_eq!(s.position(), (off + buf_li.len()) as u64);

    let mut plain_li = vec![0u8; 180];
    rng.fill(&mut plain_li);
    let mut cipher_li = plain_li.clone();
    s.seek(off as u64).xor_keystream(&mut cipher_li);
    assert_ne!(cipher_li, plain_li);
    s.seek(off as u64).xor_keystream(&mut cipher_li);
    assert_eq!(cipher_li, plain_li);
  }

  let mut reader = ihash_seed::keystream(seed);
  let mut direct = ihash_seed::stream(&[], seed);
  let mut unseeded = Stream::new(&key_li);
  let mut unseeded_exp_li = [0u8; 64];
  hash_xof(&key_li, &mut unseeded_exp_li);
  let mut unseeded_out_li = [0u8; 64];
  unseeded.fill(&mut unseeded_out_li);
  assert_eq!(unseeded_out_li, unseeded_exp_li);

  let mut r_buf_li = [0u8; 128];
  let mut d_buf_li = [0u8; 128];
  let read_len = reader.read(&mut r_buf_li)?;
  assert_eq!(read_len, r_buf_li.len());
  direct.fill(&mut d_buf_li);
  assert_eq!(r_buf_li, d_buf_li);
  OK
}

#[cfg(feature = "cpu")]
#[test]
fn cpu_stream_matches_hw_stream() -> Void {
  let key_li = b"stream-cipher-parity-key-with-more-than-sixty-four-bytes-0123456789abcdef";
  let seed = 987_654_321;

  let mut hw_out_li = vec![0u8; 1024];
  ihash_seed::hash_xof(key_li, seed, &mut hw_out_li);

  let mut cpu_out_li = vec![0u8; 1024];
  cpu::seed::hash_xof(key_li, seed, &mut cpu_out_li);
  assert_eq!(hw_out_li, cpu_out_li);

  let mut fb_out_li = vec![0u8; 1024];
  cpu::seed::hash_xof_with_level(key_li, seed, &mut fb_out_li, Level::baseline());
  assert_eq!(hw_out_li, fb_out_li);

  let mut s_hw = ihash_seed::stream(key_li, seed);
  let mut s_cpu = cpu::seed::stream(key_li, seed);
  let mut p_hw_li = vec![0xAAu8; 333];
  let mut p_cpu_li = vec![0xAAu8; 333];
  s_hw.seek(19).xor_keystream(&mut p_hw_li);
  s_cpu.seek(19).xor_keystream(&mut p_cpu_li);
  assert_eq!(p_hw_li, p_cpu_li);

  let mut u_hw = Stream::new(key_li);
  let mut u_cpu = cpu::Stream::new(key_li);
  let mut pu_hw_li = [0x5Au8; 96];
  let mut pu_cpu_li = [0x5Au8; 96];
  u_hw.xor_keystream(&mut pu_hw_li);
  u_cpu.xor_keystream(&mut pu_cpu_li);
  assert_eq!(pu_hw_li, pu_cpu_li);

  let carry_off = 32 + (((1u64 << 32) - 2) * 16);
  let mut hi_hw_li = vec![0x3Cu8; 160];
  let mut hi_cpu_li = hi_hw_li.clone();
  s_hw.seek(carry_off).xor_keystream(&mut hi_hw_li);
  s_cpu.seek(carry_off).xor_keystream(&mut hi_cpu_li);
  assert_eq!(hi_hw_li, hi_cpu_li);
  s_hw.seek(carry_off).xor_keystream(&mut hi_hw_li);
  assert_eq!(hi_hw_li, vec![0x3Cu8; 160]);

  let mut ks_hw = ihash_seed::keystream(seed);
  let mut ks_cpu = cpu::seed::keystream_with_level(seed, Level::baseline());
  assert_eq!(ks_cpu, cpu::seed::keystream(seed));
  let mut k_hw_li = [0u8; 96];
  let mut k_cpu_li = [0u8; 96];
  ks_hw.fill(&mut k_hw_li);
  ks_cpu.fill(&mut k_cpu_li);
  assert_eq!(k_hw_li, k_cpu_li);
  assert_ne!(ks_cpu, cpu::seed::keystream(seed));
  OK
}
