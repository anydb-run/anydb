use core::iter;

use myers_dist::{
  Cost, Error, common_prefix_len, common_prefix_len_scalar, common_suffix_len,
  common_suffix_len_scalar, dp_bytes_scalar, edit_bytes, try_distance_bytes,
  try_distance_bytes_less_equal, try_distance_chars, try_distance_chars_less_equal,
  try_distance_str, try_distance_str_less_equal, try_edit_bytes, try_edit_chars, try_edit_str,
};

struct Rng(u64);

impl Rng {
  fn next(&mut self) -> u64 {
    let mut x = self.0;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    self.0 = x;
    x
  }

  fn range(&mut self, bound: usize) -> usize {
    if bound == 0 {
      0
    } else {
      (self.next() as usize) % bound
    }
  }
}

/// Unstripped textbook full-matrix DP for exact reference verification.
fn ref_weighted_dp<T: PartialEq>(left: &[T], right: &[T], cost: Cost) -> u64 {
  let rows = left.len();
  let cols = right.len();
  let mut dp = vec![vec![0u128; cols + 1]; rows + 1];
  for (i, row) in dp.iter_mut().enumerate() {
    row[0] = i as u128 * cost.del as u128;
  }
  for (j, cell) in dp[0].iter_mut().enumerate() {
    *cell = j as u128 * cost.ins as u128;
  }
  for i in 1..=rows {
    for j in 1..=cols {
      let sub = if left[i - 1] == right[j - 1] {
        0u128
      } else {
        cost.sub as u128
      };
      let replace = dp[i - 1][j - 1] + sub;
      let delete = dp[i - 1][j] + cost.del as u128;
      let insert = dp[i][j - 1] + cost.ins as u128;
      dp[i][j] = replace.min(delete).min(insert);
    }
  }
  dp[rows][cols] as u64
}

fn fill_bytes(rng: &mut Rng, len: usize, alphabet: usize, out: &mut Vec<u8>) {
  out.clear();
  for _ in 0..len {
    out.push((rng.next() as usize % alphabet) as u8);
  }
}

fn make_unicode_str(rng: &mut Rng, len: usize) -> String {
  const POOL: &[char] = &[
    'a', 'b', 'c', '\0', 'é', 'ß', 'α', 'β', '中', '文', '测', '试', '😀', '🚀', '🦀', '🎉',
  ];
  let mut s = String::with_capacity(len * 4);
  for _ in 0..len {
    s.push(POOL[rng.range(POOL.len())]);
  }
  s
}

#[test]
fn simd_prefix_and_suffix_match_scalar() {
  let mut rng = Rng(0xDEAD_BEEF_CAFE_BABEu64);
  for len_a in 0..=160usize {
    let mut a = vec![0u8; len_a];
    for slot in &mut a {
      *slot = (rng.next() & 0xFF) as u8;
    }
    let len_b = if len_a == 0 {
      0
    } else {
      len_a.saturating_sub(len_a % 7)
    };
    let mut b = a[..len_b].to_vec();
    if b.len() < len_a {
      b.extend(iter::repeat_n(0xAAu8, (len_a % 5).min(3)));
    }
    assert_eq!(common_prefix_len(&a, &b), common_prefix_len_scalar(&a, &b));
    assert_eq!(common_suffix_len(&a, &b), common_suffix_len_scalar(&a, &b));

    for mismatch in [0, 1, 15, 16, 17, 31, 32, 33, 63, 64, 95, 127, 159] {
      if mismatch < b.len() && mismatch < a.len() {
        let mut c = a.clone();
        c[mismatch] ^= 0x55;
        assert_eq!(
          common_prefix_len(&a, &c),
          common_prefix_len_scalar(&a, &c),
          "prefix len={len_a} mismatch={mismatch}"
        );
        assert_eq!(
          common_suffix_len(&a, &c),
          common_suffix_len_scalar(&a, &c),
          "suffix len={len_a} mismatch={mismatch}"
        );
      }
    }
  }
}

#[test]
fn simd_suffix_unequal_lengths() {
  let base = (0..120u8).collect::<Vec<u8>>();
  for extra in 0..=40usize {
    let mut longer = vec![0x77u8; extra];
    longer.extend_from_slice(&base);
    assert_eq!(
      common_suffix_len(&base, &longer),
      common_suffix_len_scalar(&base, &longer)
    );
    assert_eq!(
      common_suffix_len(&longer, &base),
      common_suffix_len_scalar(&longer, &base)
    );
    for off in [0, 1, 15, 16, 31, 32, 64, 119] {
      let mut mut_l = longer.clone();
      let idx = mut_l.len() - 1 - off;
      mut_l[idx] ^= 0xFF;
      assert_eq!(
        common_suffix_len(&base, &mut_l),
        common_suffix_len_scalar(&base, &mut_l)
      );
    }
  }
}

#[test]
fn edit_bytes_edge_and_boundaries() {
  let empty: &[u8] = &[];
  assert_eq!(edit_bytes(empty, empty), 0);
  assert_eq!(edit_bytes(b"abc", empty), 3);
  assert_eq!(edit_bytes(empty, b"abcdef"), 6);
  assert_eq!(edit_bytes(b"kitten", b"sitting"), 3);
  assert_eq!(edit_bytes(b"saturday", b"sunday"), 3);

  for len in [
    1, 31, 32, 63, 64, 65, 127, 128, 129, 191, 192, 193, 255, 256, 257, 320, 400,
  ] {
    let a: Vec<u8> = (0..len).map(|i| (i * 37 + 13) as u8).collect();
    let mut b = a.clone();
    assert_eq!(edit_bytes(&a, &b), 0);
    b.reverse();
    assert_eq!(edit_bytes(&a, &b), dp_bytes_scalar(&a, &b), "len={len} rev");
    let mut c = vec![0x00u8; 20];
    c.extend_from_slice(&a);
    c.extend_from_slice(&[0xFFu8; 20]);
    assert_eq!(edit_bytes(&a, &c), 40);
  }
}

#[test]
fn edit_bytes_10000_random_pairs_match_dp() {
  let mut rng = Rng(0x1234_5678_9ABC_DEF0u64);
  let mut a = Vec::new();
  let mut b = Vec::new();

  for case in 0..10_000usize {
    let (len_a, len_b) = match case % 5 {
      // Single-word <= 64
      0 => (rng.range(65), rng.range(65)),
      // Multi-word stack 65..=256
      1 => (65 + rng.range(192), 65 + rng.range(192)),
      // Mixed word boundary lengths
      2 => (58 + rng.range(14), 122 + rng.range(14)),
      // Full binary 0x00..=0xFF with shared prefix/suffix
      3 => (rng.range(200), rng.range(200)),
      // Heap fallback > 256
      _ => (257 + rng.range(80), 257 + rng.range(80)),
    };
    let alphabet = match case % 4 {
      0 => 2,
      1 => 4,
      2 => 26,
      _ => 256,
    };
    fill_bytes(&mut rng, len_a, alphabet, &mut a);
    fill_bytes(&mut rng, len_b, alphabet, &mut b);

    if case % 5 == 3 {
      let p_len = rng.range(24);
      let s_len = rng.range(24);
      let mut pa = vec![0xABu8; p_len];
      pa.extend_from_slice(&a);
      pa.extend(iter::repeat_n(0xCDu8, s_len));
      let mut pb = vec![0xABu8; p_len];
      pb.extend_from_slice(&b);
      pb.extend(iter::repeat_n(0xCDu8, s_len));
      a = pa;
      b = pb;
    }

    let expected = dp_bytes_scalar(&a, &b);
    let got = edit_bytes(&a, &b);
    assert_eq!(
      got,
      expected,
      "case={case} len_a={} len_b={}",
      a.len(),
      b.len()
    );
    assert_eq!(try_edit_bytes(&a, &b), Ok(expected));
  }
}

#[test]
fn unicode_and_char_slices_match_reference() {
  let mut rng = Rng(0xF0E1_D2C3_B4A5_9687u64);
  for case in 0..800usize {
    let len_a = match case % 4 {
      0 => rng.range(65),
      1 => 65 + rng.range(70),
      2 => 129 + rng.range(128),
      _ => 257 + rng.range(50),
    };
    let len_b = match case % 4 {
      0 => rng.range(65),
      1 => 65 + rng.range(70),
      2 => 129 + rng.range(128),
      _ => 257 + rng.range(50),
    };
    let sa = make_unicode_str(&mut rng, len_a);
    let sb = make_unicode_str(&mut rng, len_b);
    let ca: Vec<char> = sa.chars().collect();
    let cb: Vec<char> = sb.chars().collect();
    let expected = ref_weighted_dp(&ca, &cb, Cost::UNIT);

    assert_eq!(try_edit_str(&sa, &sb), Ok(expected as usize), "case={case}");
    assert_eq!(
      try_edit_chars(&ca, &cb),
      Ok(expected as usize),
      "case={case}"
    );
    assert_eq!(
      try_distance_str(&sa, &sb, Cost::UNIT),
      Ok(expected),
      "case={case}"
    );
    assert_eq!(
      try_distance_chars(&ca, &cb, Cost::UNIT),
      Ok(expected),
      "case={case}"
    );
  }
}

#[test]
fn utf8_prefix_suffix_boundary_edge_cases() {
  // Multi-byte chars sharing leading bytes must not split inside a char.
  assert_eq!(try_edit_str("中", "为"), Ok(1));
  assert_eq!(try_edit_str("é", "è"), Ok(1));
  assert_eq!(try_edit_str("αβγ", "αδγ"), Ok(1));
  // Continuation byte coincidence at tail (U+00E9 ends with 0xA9, U+4E19 ends with 0xA9).
  assert_eq!(try_edit_str("\u{00E9}", "\u{4E19}"), Ok(1));
  // Shared Unicode prefix/suffix with ASCII middle.
  assert_eq!(try_edit_str("前缀kitten后缀", "前缀sitting后缀"), Ok(3));
  assert_eq!(try_edit_str("🚀🎉abc🦀", "🚀🎉defg🦀"), Ok(4));
}

#[test]
fn weighted_and_zero_cost_match_unstripped_dp() {
  let costs = [
    Cost::UNIT,
    Cost::new(0, 0, 0),
    Cost::new(0, 1, 1),
    Cost::new(1, 0, 1),
    Cost::new(1, 1, 0),
    Cost::new(0, 3, 2),
    Cost::new(3, 0, 2),
    Cost::new(2, 5, 0),
    Cost::new(0, 0, 7),
    Cost::new(2, 3, 5),
    Cost::new(7, 1, 4),
    Cost::new(1, 7, 100),
  ];

  let mut rng = Rng(0xA5A5_5A5A_1122_3344u64);
  for case in 0..400usize {
    let cost = costs[case % costs.len()];
    let len_a = rng.range(48);
    let len_b = rng.range(48);
    let mut a = Vec::new();
    let mut b = Vec::new();
    fill_bytes(&mut rng, len_a, 6, &mut a);
    fill_bytes(&mut rng, len_b, 6, &mut b);

    // Add shared prefix/suffix bytes to verify stripping invariance for zero/asymmetric costs.
    if case % 2 == 0 {
      let mut pa = vec![1u8, 2, 3, 2];
      pa.extend_from_slice(&a);
      pa.extend_from_slice(&[4, 5, 4]);
      let mut pb = vec![1u8, 2, 3, 2];
      pb.extend_from_slice(&b);
      pb.extend_from_slice(&[4, 5, 4]);
      a = pa;
      b = pb;
    }

    let expected = ref_weighted_dp(&a, &b, cost);
    assert_eq!(
      try_distance_bytes(&a, &b, cost),
      Ok(expected),
      "bytes case={case} cost={cost:?}"
    );

    for max_d in [
      0u64,
      1,
      2,
      3,
      5,
      8,
      12,
      50,
      expected.saturating_sub(1),
      expected,
      expected + 1,
      u64::MAX,
    ] {
      let want = if max_d == u64::MAX {
        expected
      } else {
        expected.min(max_d + 1)
      };
      assert_eq!(
        try_distance_bytes_less_equal(&a, &b, cost, max_d),
        Ok(want),
        "bytes le case={case} cost={cost:?} max_d={max_d}"
      );
    }

    // Unicode weighted parity on a subset.
    if case % 4 == 0 {
      let u_len_a = rng.range(36);
      let u_len_b = rng.range(36);
      let sa = make_unicode_str(&mut rng, u_len_a);
      let sb = make_unicode_str(&mut rng, u_len_b);
      let ca: Vec<char> = sa.chars().collect();
      let cb: Vec<char> = sb.chars().collect();
      let want_u = ref_weighted_dp(&ca, &cb, cost);
      assert_eq!(try_distance_str(&sa, &sb, cost), Ok(want_u));
      assert_eq!(try_distance_chars(&ca, &cb, cost), Ok(want_u));
      for max_d in [0u64, 1, 4, want_u.saturating_sub(1), want_u, u64::MAX] {
        let cap = if max_d == u64::MAX {
          want_u
        } else {
          want_u.min(max_d + 1)
        };
        assert_eq!(try_distance_str_less_equal(&sa, &sb, cost, max_d), Ok(cap));
        assert_eq!(
          try_distance_chars_less_equal(&ca, &cb, cost, max_d),
          Ok(cap)
        );
      }
    }
  }
}

#[test]
fn unit_cutoff_above_stack_length() {
  let a = vec![b'a'; 120];
  let mut b = a.clone();
  b[10] = b'x';
  b[50] = b'y';
  b[100] = b'z';
  assert_eq!(try_distance_bytes_less_equal(&a, &b, Cost::UNIT, 2), Ok(3));
  assert_eq!(try_distance_bytes_less_equal(&a, &b, Cost::UNIT, 3), Ok(3));
  assert_eq!(try_distance_bytes_less_equal(&a, &b, Cost::UNIT, 10), Ok(3));

  let long_b = vec![b'a'; 400];
  assert_eq!(
    try_distance_bytes_less_equal(&a, &long_b, Cost::UNIT, 5),
    Ok(6)
  );
}

#[test]
fn negative_cost_rejected() {
  assert_eq!(Cost::try_new(-1, 1, 1), Err(Error::NegativeCost));
  assert_eq!(Cost::try_new(1, -1, 1), Err(Error::NegativeCost));
  assert_eq!(Cost::try_new(1, 1, -1), Err(Error::NegativeCost));
  assert_eq!(Cost::try_new(0, 0, 0), Ok(Cost::new(0, 0, 0)));
}
