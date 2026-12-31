use aok::{OK, Void};
use ec_simd::{Codec, Error, mul_add_slice, mul_slice, xor_slice};

fn scalar_mul(a: u8, mut b: u8) -> u8 {
  let mut p = 0_u8;
  let mut aa = a;
  for _ in 0..8 {
    if (b & 1) != 0 {
      p ^= aa;
    }
    let carry = aa & 0x80;
    aa <<= 1;
    if carry != 0 {
      aa ^= 0x1d;
    }
    b >>= 1;
  }
  p
}

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

#[test]
fn gf_kernels_match_scalar_exhaustive() -> Void {
  let len_li = [
    0_usize, 1, 7, 15, 16, 17, 31, 32, 33, 63, 64, 65, 255, 257, 4096,
  ];
  let input: Vec<u8> = (0_usize..4096)
    .map(|i| (i.wrapping_mul(37) ^ 0xa5) as u8)
    .collect();

  for coeff in 0..=255_u8 {
    for &len in &len_li {
      let src = &input[..len];
      let mut out_mul = vec![0_u8; len];
      mul_slice(coeff, src, &mut out_mul);
      for (i, (&got, &byte)) in out_mul.iter().zip(src).enumerate() {
        assert_eq!(
          got,
          scalar_mul(coeff, byte),
          "mul c={coeff} len={len} i={i}"
        );
      }

      let seed: Vec<u8> = (0..len).map(|i| (i as u8) ^ 0x5a).collect();
      let mut out_ma = seed.clone();
      mul_add_slice(coeff, src, &mut out_ma);
      for (i, ((&got, &base), &byte)) in out_ma.iter().zip(&seed).zip(src).enumerate() {
        assert_eq!(
          got,
          base ^ scalar_mul(coeff, byte),
          "mul_add c={coeff} len={len} i={i}"
        );
      }
    }
  }

  let mut xor_out: Vec<u8> = (0..257).map(|i| i as u8).collect();
  let expected: Vec<u8> = xor_out
    .iter()
    .zip(&input[..257])
    .map(|(a, b)| a ^ b)
    .collect();
  xor_slice(&input[..257], &mut xor_out);
  assert_eq!(xor_out, expected);
  OK
}

#[test]
fn roundtrip_and_reconstruct_profiles() -> Void {
  for (k, m) in [
    (2, 2),
    (3, 2),
    (3, 3),
    (4, 2),
    (6, 2),
    (6, 3),
    (8, 4),
    (12, 4),
    (16, 4),
  ] {
    let codec = Codec::new(k, m)?;
    let len_li: &[usize] = if matches!((k, m), (3, 3) | (4, 2) | (8, 4) | (12, 4) | (16, 4)) {
      &[33, 1025, 4097, 16384, 32768, 131072]
    } else {
      &[1025]
    };
    for &shard_len in len_li {
      let orig_data: Vec<Vec<u8>> = (0..k)
        .map(|s| {
          (0..shard_len)
            .map(|i| ((s * 53 + i * 17 + 11) % 256) as u8)
            .collect()
        })
        .collect();
      let mut parity_buf: Vec<Vec<u8>> = (0..m).map(|_| vec![0_u8; shard_len]).collect();
      let data_ref: Vec<&[u8]> = orig_data.iter().map(Vec::as_slice).collect();
      let mut parity_mut: Vec<&mut [u8]> = parity_buf.iter_mut().map(Vec::as_mut_slice).collect();
      codec.encode(&data_ref, &mut parity_mut)?;

      let mut full = orig_data.clone();
      full.extend(parity_buf.clone());

      // Case 1: drop first m data shards.
      let drop_data: Vec<usize> = (0..m.min(k)).collect();
      verify_recovery(&codec, &full, &drop_data)?;

      // Case 2: drop all parity shards.
      let drop_parity: Vec<usize> = (k..k + m).collect();
      verify_recovery(&codec, &full, &drop_parity)?;

      // Case 3: drop alternating data and parity shards up to m.
      let drop_mixed: Vec<usize> = (0..m)
        .map(|i| if i % 2 == 0 { i % k } else { k + (i / 2) })
        .collect();
      verify_recovery(&codec, &full, &drop_mixed)?;
    }
  }
  OK
}

fn verify_recovery(codec: &Codec, full: &[Vec<u8>], drop_li: &[usize]) -> Void {
  let total = codec.total_cnt();
  let mut work: Vec<Vec<u8>> = full.to_vec();
  let mut present_li = vec![true; total];
  for &idx in drop_li {
    work[idx].fill(0xee);
    present_li[idx] = false;
  }
  let mut refs: Vec<&mut [u8]> = work.iter_mut().map(Vec::as_mut_slice).collect();
  codec.reconstruct(&mut refs, &present_li)?;
  assert_eq!(work, full);
  OK
}

#[test]
fn rejects_invalid_inputs() -> Void {
  assert_eq!(Codec::new(0, 2).unwrap_err(), Error::InvalidProfile);
  assert_eq!(Codec::new(4, 0).unwrap_err(), Error::InvalidProfile);
  assert_eq!(Codec::new(200, 56).unwrap_err(), Error::InvalidProfile);

  let codec = Codec::new(4, 2)?;
  let d = vec![0_u8; 32];
  let mut p0 = vec![0_u8; 32];
  let mut p1 = vec![0_u8; 32];
  assert!(matches!(
    codec.encode(&[&d, &d, &d], &mut [&mut p0, &mut p1]),
    Err(Error::ShardCountMismatch { .. })
  ));
  let short = vec![0_u8; 16];
  assert!(matches!(
    codec.encode(&[&d, &short, &d, &d], &mut [&mut p0, &mut p1]),
    Err(Error::ShardLenMismatch { .. })
  ));

  let mut work: Vec<Vec<u8>> = (0..6).map(|_| vec![0_u8; 32]).collect();
  let mut refs: Vec<&mut [u8]> = work.iter_mut().map(Vec::as_mut_slice).collect();
  let present_li = [false, false, false, true, true, true];
  assert!(matches!(
    codec.reconstruct(&mut refs, &present_li),
    Err(Error::TooManyMissing {
      missing: 3,
      max_parity: 2
    })
  ));
  OK
}

#[test]
fn normalized_cauchy_and_erasure_pattern() -> Void {
  for (k, p) in [(1, 1), (2, 5), (5, 3), (254, 1), (1, 254), (127, 128)] {
    let codec = Codec::new(k, p)?;
    // Unit vectors expose every coefficient independently.
    let mut stripe = vec![vec![0; k]; k + p];
    let (data, parity) = stripe.split_at_mut(k);
    for (i, row) in data.iter_mut().enumerate() {
      row[i] = 1;
    }
    let src: Vec<_> = data.iter().map(Vec::as_slice).collect();
    let mut dst: Vec<_> = parity.iter_mut().map(Vec::as_mut_slice).collect();
    codec.encode(&src, &mut dst)?;
    for (i, row) in parity.iter().enumerate() {
      for (j, &v) in row.iter().enumerate() {
        assert_eq!(scalar_mul(v, (i ^ (p + j)) as u8), (p + j) as u8);
      }
    }
    if k + p <= 8 {
      for mask in 0_u32..1 << (k + p) {
        if mask.count_ones() as usize <= p {
          let lost: Vec<_> = (0..k + p).filter(|i| mask & (1 << i) != 0).collect();
          verify_recovery(&codec, &stripe, &lost)?;
        }
      }
    } else {
      verify_recovery(&codec, &stripe, &(0..p).collect::<Vec<_>>())?;
      verify_recovery(&codec, &stripe, &(k..k + p).collect::<Vec<_>>())?;
    }
  }
  OK
}

#[test]
fn empty_shard_still_checks_loss_limit() -> Void {
  let codec = Codec::new(1, 1)?;
  let mut stripe: [&mut [u8]; 2] = [&mut [], &mut []];
  codec.reconstruct(&mut stripe, &[false, true])?;
  assert_eq!(
    codec.reconstruct(&mut stripe, &[false, false]),
    Err(Error::TooManyMissing {
      missing: 2,
      max_parity: 1
    })
  );
  OK
}

#[test]
fn degraded_range_read() -> Void {
  let codec = Codec::new(12, 4)?;
  let len = (1_usize << 20).div_ceil(12);
  let mut stripe: Vec<Vec<u8>> = (0..16)
    .map(|i| {
      (0..len)
        .map(|j| ((i * 41 + j) ^ (j >> (i % 7))) as u8)
        .collect()
    })
    .collect();
  let (data, parity) = stripe.split_at_mut(12);
  let src: Vec<_> = data.iter().map(Vec::as_slice).collect();
  let mut dst: Vec<_> = parity.iter_mut().map(Vec::as_mut_slice).collect();
  codec.encode(&src, &mut dst)?;
  verify_recovery(&codec, &stripe, &[0, 7, 12, 14])?;
  let mut mask = [true; 16];
  for i in [0, 7, 12, 14] {
    mask[i] = false;
  }
  let range = 315..8700;
  let expected = stripe[7][range.clone()].to_vec();
  let mut output = vec![0x5a; range.len()];
  let mut part: Vec<_> = stripe
    .iter_mut()
    .zip(mask)
    .map(|(s, ok)| {
      if ok {
        &mut s[range.clone()]
      } else {
        &mut s[..0]
      }
    })
    .collect();
  part[7] = &mut output;
  codec.reconstruct_data(&mut part, &mask)?;
  assert_eq!(part[7], expected);
  assert!(part[0].is_empty());
  assert!(part[12].is_empty());
  OK
}

#[test]
fn fused_parity_matches_scalar_at_vector_boundary() -> Void {
  // Two full product groups and one remaining shard, with nonzero output buffers.
  let (k, p) = (9, 3);
  let codec = Codec::new(k, p)?;
  for len in [255, 256, 257, 287, 288] {
    let mut stripe: Vec<Vec<u8>> = (0..k + p)
      .map(|i| (0..len).map(|j| (i * 47 + j * 11 + 5) as u8).collect())
      .collect();
    let (data, parity) = stripe.split_at_mut(k);
    let src: Vec<_> = data.iter().map(Vec::as_slice).collect();
    let mut dst: Vec<_> = parity.iter_mut().map(Vec::as_mut_slice).collect();
    codec.encode(&src, &mut dst)?;
    for (row, got) in parity.iter().enumerate() {
      let mut expected = vec![0; len];
      for (i, input) in src.iter().enumerate() {
        let z = (p + i) as u8;
        let coeff = (1..=u8::MAX)
          .find(|&c| scalar_mul(c, row as u8 ^ z) == z)
          .unwrap();
        for (out, &byte) in expected.iter_mut().zip(*input) {
          *out ^= scalar_mul(coeff, byte);
        }
      }
      assert_eq!(got, &expected, "len={len}, row={row}");
    }
    verify_recovery(&codec, &stripe, &[4])?;
    verify_recovery(&codec, &stripe, &[0, 8, k])?;
  }
  OK
}

#[test]
fn multi_output_recovery_groups_and_single_loss_without_p0() -> Void {
  for (k, p) in [(8, 6), (12, 8), (16, 8)] {
    let codec = Codec::new(k, p)?;
    for shard_len in [97_usize, 4096, 16385] {
      let mut stripe: Vec<Vec<u8>> = (0..k + p)
        .map(|i| {
          (0..shard_len)
            .map(|j| (i.wrapping_mul(73) ^ j.wrapping_mul(19) ^ 0x3c) as u8)
            .collect()
        })
        .collect();
      let (data, parity) = stripe.split_at_mut(k);
      let src: Vec<_> = data.iter().map(Vec::as_slice).collect();
      let mut dst: Vec<_> = parity.iter_mut().map(Vec::as_mut_slice).collect();
      codec.encode(&src, &mut dst)?;

      // Single data loss with parity[0] absent (`active.len() == 1` tiled path).
      verify_recovery(&codec, &stripe, &[2, k])?;

      // Multi-output recovery (`active.len() = 5, 6, 7, 8`) grouped in 4/3/2/1 batches.
      for loss_n in 5..=p {
        let drop_data: Vec<usize> = (0..loss_n).map(|i| (i * 2) % k).collect();
        verify_recovery(&codec, &stripe, &drop_data)?;
      }

      // Degraded `reconstruct_data` requesting 5 non-contiguous data shards `[0, 1, 3, 5, 7]`
      // with parity[0] (`k`) also absent.
      if p >= 6 {
        let drop = [0usize, 1, 3, 5, 7, k];
        let mut mask = vec![true; k + p];
        for &idx in &drop {
          mask[idx] = false;
        }
        let mut work: Vec<Vec<u8>> = stripe
          .iter()
          .enumerate()
          .map(|(i, s)| {
            if mask[i] {
              s.clone()
            } else if i < k {
              vec![0xaa; shard_len]
            } else {
              Vec::new()
            }
          })
          .collect();
        let mut refs: Vec<&mut [u8]> = work.iter_mut().map(Vec::as_mut_slice).collect();
        codec.reconstruct_data(&mut refs, &mask)?;
        for idx in [0usize, 1, 3, 5, 7] {
          assert_eq!(work[idx], stripe[idx], "degraded k={k} p={p} idx={idx}");
        }
      }
    }
  }
  OK
}
