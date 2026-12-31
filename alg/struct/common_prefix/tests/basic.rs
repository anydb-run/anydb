use common_prefix::{common_prefix_len, common_prefix_len_scalar};

#[test]
fn simd_and_scalar_match_across_boundaries() {
  let mut base = [0u8; 128];
  for (idx, byte) in base.iter_mut().enumerate() {
    *byte = ((idx * 73 + 19) & 0xff) as u8;
  }
  for len in 0..=base.len() {
    let a = &base[..len];
    assert_eq!(common_prefix_len(a, a), len);
    for diff in [0usize, 1, 15, 16, 17, 31, 32, 33, 47, 63, 64, 127] {
      if diff >= len {
        continue;
      }
      let mut b = a.to_vec();
      b[diff] ^= 1;
      assert_eq!(
        common_prefix_len(a, &b),
        common_prefix_len_scalar(a, &b),
        "len={len} diff={diff}"
      );
      assert_eq!(common_prefix_len(a, &b), diff);
    }
  }
}

#[test]
fn unequal_lengths_and_empty_inputs() {
  assert_eq!(common_prefix_len(b"", b""), 0);
  assert_eq!(common_prefix_len(b"abc", b""), 0);
  assert_eq!(common_prefix_len(b"", b"abc"), 0);
  assert_eq!(common_prefix_len(b"abcdef", b"abc"), 3);
  assert_eq!(common_prefix_len(b"abc", b"abcdef"), 3);
  assert_eq!(common_prefix_len(b"abcdef", b"abcxyz"), 3);
  assert_eq!(common_prefix_len_scalar(b"abcdef", b"abcxyz"), 3);
}
