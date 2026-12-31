use vec_dist::{
  BinaryCode, BinaryQuantizer, Error, cosine_f32, cosine_f32_le, dot_f32, dot_f32_le,
  dot_f32_scalar, fwht_in_place, l1_f32, l1_f32_le, l2_f32, l2_norm_f32, l2_norm_f32_le, l2_sq_f32,
  l2_sq_f32_le, l2_sq_f32_scalar,
};

struct Rng(u64);

impl Rng {
  fn next_f32(&mut self) -> f32 {
    let mut x = self.0;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    self.0 = x;
    ((x >> 40) as f32 / ((1u32 << 24) as f32)) * 2.0 - 1.0
  }
}

fn to_le(v: &[f32]) -> Vec<u8> {
  v.iter().flat_map(|x| x.to_le_bytes()).collect()
}

#[test]
fn simd_matches_scalar_and_le_bytes() {
  let mut rng = Rng(0x243F_6A88_85A3_08D3);
  for dim in [0usize, 1, 2, 3, 4, 7, 8, 15, 16, 31, 64, 127, 1536] {
    let a: Vec<f32> = (0..dim).map(|_| rng.next_f32()).collect();
    let b: Vec<f32> = (0..dim).map(|_| rng.next_f32()).collect();
    let a_le = to_le(&a);
    let b_le = to_le(&b);

    let tol = 1e-3 * (dim.max(1) as f32).sqrt();
    assert!((l2_sq_f32(&a, &b).unwrap() - l2_sq_f32_scalar(&a, &b)).abs() <= tol);
    assert!((l2_sq_f32_le(&a_le, &b_le).unwrap() - l2_sq_f32_scalar(&a, &b)).abs() <= tol);
    assert!((dot_f32(&a, &b).unwrap() - dot_f32_scalar(&a, &b)).abs() <= tol);
    assert!((dot_f32_le(&a_le, &b_le).unwrap() - dot_f32_scalar(&a, &b)).abs() <= tol);
    assert!((l1_f32(&a, &b).unwrap() - l1_f32_le(&a_le, &b_le).unwrap()).abs() <= tol);
    assert!((l2_norm_f32(&a) - l2_norm_f32_le(&a_le).unwrap()).abs() <= 1e-6);
    if dim > 0 {
      assert!(
        (l2_f32(&a, &b).unwrap() - (l2_sq_f32_scalar(&a, &b) as f64).sqrt()).abs() <= tol as f64
      );
      assert!((cosine_f32(&a, &b).unwrap() - cosine_f32_le(&a_le, &b_le).unwrap()).abs() <= 1e-5);
    }
  }
}

#[test]
fn errors_and_zero_cosine() {
  assert_eq!(
    dot_f32(&[1.0, 2.0], &[1.0]),
    Err(Error::DimensionMismatch { left: 2, right: 1 })
  );
  assert_eq!(
    l2_sq_f32_le(&[1, 2, 3], &[1, 2, 3]),
    Err(Error::InvalidByteLength)
  );
  assert_eq!(l2_norm_f32_le(&[1, 2]), Err(Error::InvalidByteLength));
  assert!(matches!(
    BinaryQuantizer::new(0, 1),
    Err(Error::EmptyVector)
  ));
  assert!(cosine_f32(&[0.0, 0.0], &[1.0, 2.0]).unwrap().is_nan());
}

#[test]
fn fwht_involution_and_binary_quantizer_correlation() {
  let mut rng = Rng(0x1319_8A2E_0370_7344);
  let orig: Vec<f32> = (0..64).map(|_| rng.next_f32()).collect();
  let mut buf = orig.clone();
  fwht_in_place(&mut buf).unwrap();
  fwht_in_place(&mut buf).unwrap();
  for (&a, &b) in orig.iter().zip(buf.iter()) {
    assert!((a - b).abs() < 1e-4);
  }

  let dim = 256usize;
  let quant = BinaryQuantizer::new(dim, 0xCAFE_BABE).unwrap();
  let query: Vec<f32> = (0..dim).map(|_| rng.next_f32()).collect();
  let rot_q = quant.rotate(&query).unwrap();

  let mut exact_li = Vec::new();
  let mut est_li = Vec::new();
  for _ in 0..64 {
    let base: Vec<f32> = (0..dim).map(|_| rng.next_f32()).collect();
    let code = quant.encode(&base).unwrap();
    exact_li.push(dot_f32(&query, &base).unwrap());
    est_li.push(quant.estimate_dot_rotated(&rot_q, &code).unwrap());
  }

  // Verify strong positive Pearson correlation between exact and 1-bit estimated inner products.
  let mean_e = exact_li.iter().sum::<f32>() / exact_li.len() as f32;
  let mean_q = est_li.iter().sum::<f32>() / est_li.len() as f32;
  let mut cov = 0.0f64;
  let mut ve = 0.0f64;
  let mut vq = 0.0f64;
  for (&e, &q) in exact_li.iter().zip(est_li.iter()) {
    let de = (e - mean_e) as f64;
    let dq = (q - mean_q) as f64;
    cov += de * dq;
    ve += de * de;
    vq += dq * dq;
  }
  let corr = cov / (ve * vq).sqrt();
  assert!(corr > 0.7, "expected correlation > 0.7, got {corr}");
}

#[test]
fn fwht_rejects_empty_and_non_power_of_two() {
  assert_eq!(fwht_in_place(&mut []), Err(Error::EmptyVector));
  for len in [3usize, 5, 6, 7, 9, 12] {
    let mut buf = vec![1.0f32; len];
    assert_eq!(
      fwht_in_place(&mut buf),
      Err(Error::DimensionMismatch {
        left: len.next_power_of_two(),
        right: len,
      })
    );
  }

  let mut single = [42.5f32];
  assert_eq!(fwht_in_place(&mut single), Ok(()));
  assert_eq!(single, [42.5f32]);

  for len in [2usize, 4, 8, 16] {
    let orig: Vec<f32> = (0..len).map(|i| (i as f32) - 1.5).collect();
    let mut buf = orig.clone();
    assert_eq!(fwht_in_place(&mut buf), Ok(()));
    assert_eq!(fwht_in_place(&mut buf), Ok(()));
    for (&a, &b) in orig.iter().zip(buf.iter()) {
      assert!((a - b).abs() < 1e-5);
    }
  }
}

#[test]
fn estimate_rejects_invalid_binary_code_words() {
  let quant = BinaryQuantizer::new(8, 1).unwrap();
  let rot = vec![1.0f32; 8];
  let empty_code = BinaryCode {
    bit_li: vec![],
    norm: 1.0,
    cos_factor: 0.5,
  };
  assert_eq!(
    quant.estimate_dot_rotated(&rot, &empty_code),
    Err(Error::DimensionMismatch { left: 1, right: 0 })
  );
  assert_eq!(
    quant.estimate_l2_sq_rotated(&rot, 8.0, &empty_code),
    Err(Error::DimensionMismatch { left: 1, right: 0 })
  );

  let quant128 = BinaryQuantizer::new(128, 7).unwrap();
  let rot128 = vec![0.5f32; 128];
  let short_code = BinaryCode {
    bit_li: vec![0u64],
    norm: 1.0,
    cos_factor: 0.5,
  };
  assert_eq!(
    quant128.estimate_dot_rotated(&rot128, &short_code),
    Err(Error::DimensionMismatch { left: 2, right: 1 })
  );
  assert_eq!(
    quant128.estimate_l2_sq_rotated(&rot128, 32.0, &short_code),
    Err(Error::DimensionMismatch { left: 2, right: 1 })
  );

  let zero_norm_short = BinaryCode {
    bit_li: vec![0u64],
    norm: 0.0,
    cos_factor: 0.0,
  };
  assert_eq!(
    quant128.estimate_dot_rotated(&rot128, &zero_norm_short),
    Err(Error::DimensionMismatch { left: 2, right: 1 })
  );

  let long_code = BinaryCode {
    bit_li: vec![0u64; 3],
    norm: 1.0,
    cos_factor: 0.5,
  };
  assert_eq!(
    quant128.estimate_dot_rotated(&rot128, &long_code),
    Err(Error::DimensionMismatch { left: 2, right: 3 })
  );
}

#[test]
fn splitmix64_sign_bits_match_frozen_stream() -> Result<(), Error> {
  for (seed, expected) in [(0_u64, 1.0_f32), (1, -1.0), (0xCAFE_BABE, -1.0)] {
    let quant = BinaryQuantizer::new(1, seed)?;
    let rotated = quant.rotate(&[1.0])?;
    assert_eq!(rotated, vec![expected], "seed {seed}");
  }
  Ok(())
}
